//! Prompt dispatch, FIFO queuing, mid-turn steering, cancellation, cross-session delegation, and turn execution.

use std::collections::BTreeMap;
use std::time::Instant;

use serde_json::json;
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::acp::{ContentBlock, SessionPromptResult, StopReason};
use crate::client::SteerOutcome;
use crate::error::AcpdError;
use crate::hub::{
    AgentActivityState, ChildCompletedEvent, ChildCompletionStatus, Envelope,
    PromptAttachmentInput, PromptCancelRequest, PromptDispatchMode, PromptQueueControlRequest,
    PromptSendRequest, SendToSessionRequest, SessionStatus, SteerPhase, TranscriptDeltaOp,
    TranscriptEntry,
};
use crate::now_rfc3339;
use crate::reducer::SessionState;

use super::connection::ConnectOwner;
use super::hook::BeforePromptHookOutcome;
use super::{
    new_msg_id, AcpdEngine, CompactionInterrupt, LiveAgentHandle, ManagedSession,
    PendingBoundaryCompaction, QueuedPrompt, TurnInterrupt,
};

mod attachments;
mod compaction;
mod config;
mod guards;
mod reservation;
mod settlement;

pub(super) use attachments::build_blocks_from_attachments;
pub(super) use reservation::try_reserve_turn_status;

use compaction::CompactionExit;
use guards::{CompactionGuard, TurnGuard};
use reservation::{apply_before_prompt_rewrite, try_reserve_compaction};

impl AcpdEngine {
    pub(super) async fn handle_prompt_send(&self, corr_id: String, req: PromptSendRequest) {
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
            sess.mid_turn_auto_compact_streak = 0;
            sess.touch_activity();
            let running = sess.compacting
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

        let mut item = QueuedPrompt {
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
            is_child_completion_notification: false,
            is_compaction_auto_continue: false,
            child_completion_entry_id: None,
            config_overrides: staged_config_snapshot,
            restore_config_after_turn: req.restore_config_after_turn,
            created_at: now_rfc3339(),
            suppress_user_entry: false,
            before_prompt_evaluated: false,
        };

        let has_prompt_content = !item.prompt.trim().is_empty()
            || item.blocks.iter().any(|b| match b {
                ContentBlock::Text { text } => !text.trim().is_empty(),
                _ => true,
            })
            || !item.attachments.is_empty();

        if is_running {
            match req.dispatch_mode {
                PromptDispatchMode::Steer => {
                    let (
                        client_opt,
                        acp_sid_opt,
                        agent_id,
                        advertised_method,
                        cur_compacting,
                        cur_steer_phase,
                        steer_buf_empty,
                    ) = {
                        let map = self.inner.sessions.lock().await;
                        let Some(sess) = map.get(&req.session_id) else {
                            self.emit_error(
                                corr_id,
                                "session_not_found",
                                format!("session \"{}\" not found", req.session_id),
                            );
                            return;
                        };
                        (
                            sess.live.as_ref().map(|l| l.client.clone()),
                            sess.state.acp_session_id.clone(),
                            sess.state.header.agent_id.clone(),
                            sess.live
                                .as_ref()
                                .and_then(|l| l.init_result.resolved_steer_method()),
                            sess.compacting,
                            sess.steer_phase,
                            sess.steer_buffer.is_empty(),
                        )
                    };

                    // Tier 1: Native `_session/steering` (or advertised custom method) when:
                    // - No compaction pass is active on `acp_sid`
                    // - Live agent advertised steering support
                    // - Not already in Tier-2 awaiting/cancelling & not forceInterrupt
                    // - No per-turn model/mode override that requires a new turn boundary
                    let can_try_tier1 = !cur_compacting
                        && !req.force_interrupt
                        && cur_steer_phase == SteerPhase::Idle
                        && steer_buf_empty
                        && item.config_overrides.is_empty()
                        && has_prompt_content;

                    if can_try_tier1 {
                        if let (Some(client), Some(acp_sid), Some(primary_method)) =
                            (client_opt.clone(), acp_sid_opt.clone(), advertised_method)
                        {
                            match self
                                .evaluate_before_prompt_hook(
                                    &req.session_id,
                                    &item.prompt,
                                    &item.blocks,
                                )
                                .await
                            {
                                BeforePromptHookOutcome::Continue { prompt, blocks } => {
                                    apply_before_prompt_rewrite(&mut item, prompt, blocks);
                                    item.before_prompt_evaluated = true;
                                }
                                BeforePromptHookOutcome::Reject { reason } => {
                                    self.emit_error(corr_id, "hook_rejected", reason);
                                    return;
                                }
                            }
                            let blocks = if item.blocks.is_empty() {
                                vec![ContentBlock::Text {
                                    text: item.prompt.clone(),
                                }]
                            } else {
                                item.blocks.clone()
                            };
                            let rpc_timeout = self.inner.config.runtime.timeouts.control_rpc;
                            let mut steer_res = match tokio::time::timeout(
                                rpc_timeout,
                                client.steer_prompt(&acp_sid, blocks.clone(), &primary_method),
                            )
                            .await
                            {
                                Ok(r) => r,
                                Err(_) => Err(AcpdError::Timeout(
                                    "native steer RPC timed out".to_string(),
                                )),
                            };
                            if matches!(steer_res, Ok(SteerOutcome::UnsupportedMethod)) {
                                let fallback_method = self
                                    .find_manifest(&agent_id)
                                    .await
                                    .map(|m| m.extensions.default_steer_method.clone())
                                    .filter(|m| !m.trim().is_empty() && m != &primary_method);
                                if let Some(fm) = fallback_method {
                                    steer_res = match tokio::time::timeout(
                                        rpc_timeout,
                                        client.steer_prompt(&acp_sid, blocks, &fm),
                                    )
                                    .await
                                    {
                                        Ok(r) => r,
                                        Err(_) => Err(AcpdError::Timeout(
                                            "fallback native steer RPC timed out".to_string(),
                                        )),
                                    };
                                }
                            }

                            match steer_res {
                                Ok(SteerOutcome::Injected | SteerOutcome::StartedNewTurn) => {
                                    let mut map = self.inner.sessions.lock().await;
                                    if let Some(sess) = map.get_mut(&req.session_id) {
                                        let ops = sess.state.apply_user_prompt_rich(
                                            item.prompt,
                                            &now_rfc3339(),
                                            true,
                                            item.attachments,
                                            item.invoked_skill_label,
                                            item.compat_notice,
                                            item.source_session_id,
                                            item.source_session_title,
                                            item.delegation_depth,
                                            item.sender_device_name,
                                        );
                                        self.push_ops_and_maybe_flush(sess, ops);
                                    }
                                    let mut extra = BTreeMap::new();
                                    if let Some(id) = cmid {
                                        extra.insert("clientMessageId".to_string(), json!(id));
                                    }
                                    self.emit_ack_extra(
                                        corr_id,
                                        Some("steered".to_string()),
                                        None,
                                        extra,
                                    );
                                    return;
                                }
                                Ok(SteerOutcome::PromptRequired) => {
                                    // Agent turn finished concurrently before steer landed;
                                    // fall through cleanly to start a normal owned turn if idle,
                                    // or buffer in Tier-2 if another turn is somehow still active.
                                    let reserved_gen = {
                                        let mut map = self.inner.sessions.lock().await;
                                        self.reserve_turn_for_item_locked(
                                            &mut map,
                                            &req.session_id,
                                            &item,
                                        )
                                    };
                                    if let Some(gen) = reserved_gen {
                                        let mut extra = BTreeMap::new();
                                        if let Some(id) = cmid {
                                            extra.insert("clientMessageId".to_string(), json!(id));
                                        }
                                        self.emit_ack_extra(
                                            corr_id,
                                            Some("accepted".to_string()),
                                            None,
                                            extra,
                                        );
                                        let engine = self.clone();
                                        let session_id = req.session_id;
                                        tokio::spawn(async move {
                                            engine.run_prompt_turn(session_id, item, gen).await;
                                        });
                                        return;
                                    }
                                }
                                Ok(SteerOutcome::UnsupportedMethod | SteerOutcome::Failed)
                                | Err(_) => {
                                    // Fall through seamlessly to Tier-2 graceful/hard interrupt.
                                }
                            }
                        }
                    }

                    // Tier 2: Dedicated `steer_buffer` + Tool-Boundary graceful interrupt +
                    // manual hard-interrupt escalation (ADR-0002).
                    enum Tier2SteerAction {
                        NotFound,
                        IgnoredEmpty,
                        CompactionCancelled,
                        DispatchNow(u64),
                        DispatchBuffered(Box<QueuedPrompt>, u64),
                        Queued,
                        InterruptCompaction {
                            client_opt: Option<crate::client::AcpClient>,
                            acp_sid_opt: Option<String>,
                            compact_cancel_tx: Option<oneshot::Sender<CompactionInterrupt>>,
                            snap_turn_gen: u64,
                            snap_compact_gen: u64,
                            drained_approvals: Vec<super::PendingApprovalEntry>,
                        },
                        Steer {
                            detail: &'static str,
                            should_cancel_now: bool,
                            client_opt: Option<crate::client::AcpClient>,
                            acp_sid_opt: Option<String>,
                            turn_cancel_tx: Option<oneshot::Sender<TurnInterrupt>>,
                            snap_turn_gen: u64,
                            snap_compact_gen: u64,
                            drained_approvals: Vec<super::PendingApprovalEntry>,
                        },
                    }
                    let tier2_action = {
                        let mut map = self.inner.sessions.lock().await;
                        let mut reserved_fx = None;
                        let mut cancelled_compact_child = None;
                        let action = match map.get_mut(&req.session_id) {
                            None => Tier2SteerAction::NotFound,
                            Some(sess) if sess.compacting => {
                                // Compaction started while `before_prompt` hook or Tier-1 steer
                                // was in flight: preserve the invariant that only explicit
                                // `force_interrupt` cancels active compaction; normal steers
                                // queue FIFO to run cleanly after compaction settles.
                                if req.force_interrupt {
                                    if matches!(
                                        sess.compaction_interrupted,
                                        Some(CompactionInterrupt::UserCancelled)
                                    ) {
                                        // User cancel is already latched for this compaction
                                        // (pre-reserved or in-flight); never clear it, release
                                        // compaction, or push into `steer_buffer` where
                                        // `UserCancelled` settlement would discard the prompt.
                                        if has_prompt_content {
                                            sess.queued_prompts.push_back(item.clone());
                                            sess.state.header.queued_prompt_count =
                                                sess.queued_prompts.len() as u32;
                                            sess.is_queue_paused = true;
                                            sess.queue_pause_reason = Some("cancelled".to_string());
                                            let qop = sess.queue_replace_op();
                                            self.push_ops_and_maybe_flush(sess, vec![qop]);
                                            Tier2SteerAction::Queued
                                        } else {
                                            Tier2SteerAction::IgnoredEmpty
                                        }
                                    } else {
                                        let compact_tx = sess.active_compaction_cancel.take();
                                        if !sess.compaction_started {
                                            if let Some(tx) = compact_tx {
                                                let _ = tx.send(CompactionInterrupt::ForceSteer);
                                            }
                                            sess.compacting = false;
                                            sess.compaction_started = false;
                                            sess.compaction_interrupted = None;
                                            sess.active_compaction_gen = None;
                                            cancelled_compact_child = self
                                                .take_child_completed_event(
                                                    sess,
                                                    ChildCompletionStatus::Cancelled,
                                                    Some("Turn cancelled."),
                                                    &now_rfc3339(),
                                                );
                                            if has_prompt_content {
                                                if let Some((gen, fx)) =
                                                    self.reserve_turn_on_session(sess, &item)
                                                {
                                                    reserved_fx = Some(fx);
                                                    Tier2SteerAction::DispatchNow(gen)
                                                } else {
                                                    sess.queued_prompts.push_back(item.clone());
                                                    sess.state.header.queued_prompt_count =
                                                        sess.queued_prompts.len() as u32;
                                                    let qop = sess.queue_replace_op();
                                                    self.push_ops_and_maybe_flush(sess, vec![qop]);
                                                    Tier2SteerAction::Queued
                                                }
                                            } else if let Some(buffered) =
                                                sess.steer_buffer.pop_front()
                                            {
                                                sess.steer_phase = SteerPhase::Idle;
                                                let ops = vec![sess.steer_state_update_op()];
                                                match self.reserve_turn_on_session(sess, &buffered)
                                                {
                                                    Some((gen, fx)) => {
                                                        self.push_ops_and_maybe_flush(sess, ops);
                                                        reserved_fx = Some(fx);
                                                        Tier2SteerAction::DispatchBuffered(
                                                            Box::new(buffered),
                                                            gen,
                                                        )
                                                    }
                                                    None => {
                                                        sess.steer_buffer.push_front(buffered);
                                                        self.push_ops_and_maybe_flush(
                                                            sess,
                                                            vec![sess.steer_state_update_op()],
                                                        );
                                                        Tier2SteerAction::IgnoredEmpty
                                                    }
                                                }
                                            } else {
                                                let mut ops = Vec::new();
                                                if sess.steer_phase != SteerPhase::Idle {
                                                    sess.steer_phase = SteerPhase::Idle;
                                                    ops.push(sess.steer_state_update_op());
                                                }
                                                if !sess.queued_prompts.is_empty()
                                                    && !sess.is_queue_paused
                                                {
                                                    sess.is_queue_paused = true;
                                                    sess.queue_pause_reason =
                                                        Some("cancelled".to_string());
                                                    ops.push(sess.queue_replace_op());
                                                }
                                                if !ops.is_empty() {
                                                    self.push_ops_and_maybe_flush(sess, ops);
                                                }
                                                Tier2SteerAction::CompactionCancelled
                                            }
                                        } else {
                                            sess.compaction_interrupted =
                                                Some(CompactionInterrupt::ForceSteer);
                                            if has_prompt_content {
                                                sess.steer_buffer.push_back(item.clone());
                                            }
                                            sess.steer_phase = SteerPhase::Cancelling;
                                            let mut ops = vec![sess.steer_state_update_op()];
                                            let drained_approvals = self
                                                .drain_approvals_for_interrupt_under_sessions_lock(
                                                    &req.session_id,
                                                    sess,
                                                    &mut ops,
                                                )
                                                .await;
                                            self.push_ops_and_maybe_flush(sess, ops);
                                            Tier2SteerAction::InterruptCompaction {
                                                client_opt: sess
                                                    .live
                                                    .as_ref()
                                                    .map(|l| l.client.clone()),
                                                acp_sid_opt: sess.state.acp_session_id.clone(),
                                                compact_cancel_tx: compact_tx,
                                                snap_turn_gen: sess.active_turn_gen,
                                                snap_compact_gen: sess.compaction_gen,
                                                drained_approvals,
                                            }
                                        }
                                    }
                                } else if has_prompt_content {
                                    sess.queued_prompts.push_back(item.clone());
                                    sess.state.header.queued_prompt_count =
                                        sess.queued_prompts.len() as u32;
                                    let qop = sess.queue_replace_op();
                                    self.push_ops_and_maybe_flush(sess, vec![qop]);
                                    Tier2SteerAction::Queued
                                } else {
                                    Tier2SteerAction::IgnoredEmpty
                                }
                            }
                            Some(sess) => {
                                let still_running = matches!(
                                    sess.state.header.status,
                                    SessionStatus::Running
                                        | SessionStatus::Connecting
                                        | SessionStatus::NeedsPermission
                                );
                                if !still_running && !has_prompt_content {
                                    // Turn already settled to Idle before this empty escalation
                                    // acquired the lock: avoid flipping `steer_phase` on Idle.
                                    Tier2SteerAction::IgnoredEmpty
                                } else if has_prompt_content {
                                    if let Some((gen, fx)) =
                                        self.reserve_turn_on_session(sess, &item)
                                    {
                                        // Turn settled while attachments or Tier-1 steer ran: dispatch
                                        // immediately instead of stranding in `steer_buffer`.
                                        reserved_fx = Some(fx);
                                        Tier2SteerAction::DispatchNow(gen)
                                    } else {
                                        let escalate = req.force_interrupt
                                            || sess.steer_phase == SteerPhase::AwaitingToolBoundary;
                                        if sess.pending_compaction.as_ref().is_some_and(|p| {
                                            p.trigger == crate::acp::CompactionTrigger::Auto
                                        }) {
                                            sess.pending_compaction = None;
                                        }
                                        sess.steer_buffer.push_back(item.clone());
                                        let has_fg_tools =
                                            sess.semantic.has_active_foreground_tools();
                                        let (next_phase, detail, cancel_now) =
                                            if !has_fg_tools || escalate {
                                                (SteerPhase::Cancelling, "steer_cancelling", true)
                                            } else {
                                                (
                                                    SteerPhase::AwaitingToolBoundary,
                                                    "steer_awaiting_tool_boundary",
                                                    false,
                                                )
                                            };
                                        sess.steer_phase = next_phase;
                                        let mut ops = vec![sess.steer_state_update_op()];
                                        let (tx, drained_approvals) = if cancel_now {
                                            let tx = sess.active_turn_cancel.take();
                                            let drained = self
                                                .drain_approvals_for_interrupt_under_sessions_lock(
                                                    &req.session_id,
                                                    sess,
                                                    &mut ops,
                                                )
                                                .await;
                                            (tx, drained)
                                        } else {
                                            (None, Vec::new())
                                        };
                                        self.push_ops_and_maybe_flush(sess, ops);
                                        Tier2SteerAction::Steer {
                                            detail,
                                            should_cancel_now: cancel_now,
                                            client_opt: sess
                                                .live
                                                .as_ref()
                                                .map(|l| l.client.clone()),
                                            acp_sid_opt: sess.state.acp_session_id.clone(),
                                            turn_cancel_tx: tx,
                                            snap_turn_gen: sess.active_turn_gen,
                                            snap_compact_gen: sess.compaction_gen,
                                            drained_approvals,
                                        }
                                    }
                                } else {
                                    let escalate = req.force_interrupt
                                        || sess.steer_phase == SteerPhase::AwaitingToolBoundary;
                                    // Explicit user steering preempts any unattended auto-compaction
                                    // pending for the next tool boundary.
                                    if sess.pending_compaction.as_ref().is_some_and(|p| {
                                        p.trigger == crate::acp::CompactionTrigger::Auto
                                    }) {
                                        sess.pending_compaction = None;
                                    }
                                    let has_fg_tools = sess.semantic.has_active_foreground_tools();
                                    let (next_phase, detail, cancel_now) =
                                        if !has_fg_tools || escalate {
                                            (SteerPhase::Cancelling, "steer_cancelling", true)
                                        } else {
                                            (
                                                SteerPhase::AwaitingToolBoundary,
                                                "steer_awaiting_tool_boundary",
                                                false,
                                            )
                                        };
                                    sess.steer_phase = next_phase;
                                    let mut ops = vec![sess.steer_state_update_op()];
                                    let (tx, drained_approvals) = if cancel_now {
                                        let tx = sess.active_turn_cancel.take();
                                        let drained = self
                                            .drain_approvals_for_interrupt_under_sessions_lock(
                                                &req.session_id,
                                                sess,
                                                &mut ops,
                                            )
                                            .await;
                                        (tx, drained)
                                    } else {
                                        (None, Vec::new())
                                    };
                                    self.push_ops_and_maybe_flush(sess, ops);
                                    Tier2SteerAction::Steer {
                                        detail,
                                        should_cancel_now: cancel_now,
                                        client_opt: sess.live.as_ref().map(|l| l.client.clone()),
                                        acp_sid_opt: sess.state.acp_session_id.clone(),
                                        turn_cancel_tx: tx,
                                        snap_turn_gen: sess.active_turn_gen,
                                        snap_compact_gen: sess.compaction_gen,
                                        drained_approvals,
                                    }
                                }
                            }
                        };
                        if let Some(ev) = cancelled_compact_child {
                            self.emit_and_deliver_child_completed_locked(&mut map, ev);
                        }
                        if let Some(fx) = reserved_fx {
                            self.apply_reserved_turn_effects_locked(&mut map, &req.session_id, fx);
                        }
                        action
                    };

                    let (
                        detail,
                        should_cancel_now,
                        fresh_client_opt,
                        fresh_acp_sid_opt,
                        turn_cancel_tx,
                        snap_turn_gen,
                        snap_compact_gen,
                        drained_approvals,
                    ) = match tier2_action {
                        Tier2SteerAction::NotFound => {
                            self.emit_error(
                                corr_id,
                                "session_not_found",
                                format!("session \"{}\" not found", req.session_id),
                            );
                            return;
                        }
                        Tier2SteerAction::IgnoredEmpty => {
                            self.emit_ack(corr_id, Some("ignored_empty".to_string()), None);
                            return;
                        }
                        Tier2SteerAction::CompactionCancelled => {
                            let mut extra = BTreeMap::new();
                            if let Some(id) = cmid {
                                extra.insert("clientMessageId".to_string(), json!(id));
                            }
                            self.emit_ack_extra(
                                corr_id,
                                Some("steer_cancelling".to_string()),
                                None,
                                extra,
                            );
                            return;
                        }
                        Tier2SteerAction::Queued => {
                            let mut extra = BTreeMap::new();
                            if let Some(id) = cmid {
                                extra.insert("clientMessageId".to_string(), json!(id));
                            }
                            self.emit_ack_extra(corr_id, Some("queued".to_string()), None, extra);
                            return;
                        }
                        Tier2SteerAction::InterruptCompaction {
                            client_opt,
                            acp_sid_opt,
                            compact_cancel_tx,
                            snap_turn_gen,
                            snap_compact_gen,
                            drained_approvals,
                        } => {
                            if !drained_approvals.is_empty() {
                                self.finish_cancelled_approvals(drained_approvals).await;
                            }
                            let cancel_grace = self.inner.config.runtime.timeouts.cancel_grace;
                            if let (Some(client), Some(acp_sid)) = (client_opt, acp_sid_opt) {
                                let _ = tokio::time::timeout(cancel_grace, client.cancel(&acp_sid))
                                    .await;
                            }
                            let delivered = compact_cancel_tx
                                .is_some_and(|tx| tx.send(CompactionInterrupt::ForceSteer).is_ok());
                            if !delivered {
                                let engine = self.clone();
                                let sid = req.session_id.clone();
                                tokio::spawn(async move {
                                    tokio::time::sleep(cancel_grace).await;
                                    engine
                                        .force_settle_cancelled_if_unchanged_inner(
                                            &sid,
                                            snap_turn_gen,
                                            snap_compact_gen,
                                            true,
                                        )
                                        .await;
                                });
                            }
                            let mut extra = BTreeMap::new();
                            if let Some(id) = cmid {
                                extra.insert("clientMessageId".to_string(), json!(id));
                            }
                            self.emit_ack_extra(
                                corr_id,
                                Some("steer_cancelling".to_string()),
                                None,
                                extra,
                            );
                            return;
                        }
                        Tier2SteerAction::DispatchNow(reserved_gen) => {
                            let mut extra = BTreeMap::new();
                            if let Some(id) = cmid {
                                extra.insert("clientMessageId".to_string(), json!(id));
                            }
                            self.emit_ack_extra(corr_id, Some("accepted".to_string()), None, extra);
                            let engine = self.clone();
                            let session_id = req.session_id;
                            tokio::spawn(async move {
                                engine.run_prompt_turn(session_id, item, reserved_gen).await;
                            });
                            return;
                        }
                        Tier2SteerAction::DispatchBuffered(buffered_item, reserved_gen) => {
                            let mut extra = BTreeMap::new();
                            if let Some(id) = cmid {
                                extra.insert("clientMessageId".to_string(), json!(id));
                            }
                            self.emit_ack_extra(corr_id, Some("accepted".to_string()), None, extra);
                            let engine = self.clone();
                            let session_id = req.session_id;
                            tokio::spawn(async move {
                                engine
                                    .run_prompt_turn(session_id, *buffered_item, reserved_gen)
                                    .await;
                            });
                            return;
                        }
                        Tier2SteerAction::Steer {
                            detail,
                            should_cancel_now,
                            client_opt: fresh_client_opt,
                            acp_sid_opt: fresh_acp_sid_opt,
                            turn_cancel_tx,
                            snap_turn_gen,
                            snap_compact_gen,
                            drained_approvals,
                        } => (
                            detail,
                            should_cancel_now,
                            fresh_client_opt,
                            fresh_acp_sid_opt,
                            turn_cancel_tx,
                            snap_turn_gen,
                            snap_compact_gen,
                            drained_approvals,
                        ),
                    };

                    if should_cancel_now {
                        if !drained_approvals.is_empty() {
                            self.finish_cancelled_approvals(drained_approvals).await;
                        }
                        let cancel_grace = self.inner.config.runtime.timeouts.cancel_grace;
                        if let (Some(client), Some(acp_sid)) = (fresh_client_opt, fresh_acp_sid_opt)
                        {
                            let _ =
                                tokio::time::timeout(cancel_grace, client.cancel(&acp_sid)).await;
                        }
                        let delivered = turn_cancel_tx
                            .is_some_and(|tx| tx.send(TurnInterrupt::ForceSteer).is_ok());
                        if !delivered {
                            // No active turn waiter received the interrupt (e.g. orphaned
                            // `Running` session or mid-hook wait); arm a bounded fallback
                            // watchdog that force-settles and dispatches the steered prompt.
                            let engine = self.clone();
                            let sid = req.session_id.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(cancel_grace).await;
                                engine
                                    .force_settle_cancelled_if_unchanged_inner(
                                        &sid,
                                        snap_turn_gen,
                                        snap_compact_gen,
                                        true,
                                    )
                                    .await;
                            });
                        }
                    }

                    let mut extra = BTreeMap::new();
                    if let Some(id) = cmid {
                        extra.insert("clientMessageId".to_string(), json!(id));
                    }
                    self.emit_ack_extra(corr_id, Some(detail.to_string()), None, extra);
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

    pub(super) async fn handle_prompt_cancel(&self, corr_id: String, req: PromptCancelRequest) {
        self.cancel_session_turn_inner(&req.session_id, false).await;
        self.emit_ack(corr_id, Some("cancel_sent".to_string()), None);
    }

    /// Cancels an actively running foreground turn or compaction pass for `session_id`.
    /// When `include_detached_waiter == false` (normal `prompt.cancel`), an already-`Idle`
    /// foreground session with detached background tasks is left untouched (`TD-002a`).
    /// When `include_detached_waiter == true` (explicit `session.background_task.cancel` of a
    /// local child session), an active `detached_bg_wait_gen` waiter is also cancelled so the
    /// child stops cleanly and emits `orchestration.child_completed(cancelled)`.
    pub(super) async fn cancel_session_turn_inner(
        &self,
        session_id: &str,
        include_detached_waiter: bool,
    ) {
        // Persist cancel intent (`cancel_before_turn_start`, taken cancel senders, cleared steer)
        // under `self.inner.sessions` FIRST before waking pending `before_prompt` hooks so a
        // `FailOpen` hook returning `Continue` on a hot session always observes
        // `cancel_before_turn_start == true` in Step 1.
        let (
            client_opt,
            acp_sid_opt,
            compact_cancel_tx,
            turn_cancel_tx,
            was_active,
            detached_wait_active,
            snap_turn_gen,
            snap_compact_gen,
            has_live,
            drained_approvals,
        ) = {
            let mut map = self.inner.sessions.lock().await;
            match map.get_mut(session_id) {
                Some(sess) => {
                    let mut ops = Vec::new();
                    let was_active = sess.compacting
                        || sess.state.usage.compaction_in_progress
                        || matches!(
                            sess.state.header.status,
                            SessionStatus::Running
                                | SessionStatus::Connecting
                                | SessionStatus::NeedsPermission
                        );
                    let snap_turn_gen = sess.active_turn_gen;
                    let snap_compact_gen = sess.compaction_gen;
                    let detached_wait_active =
                        include_detached_waiter && sess.detached_bg_wait_gen == Some(snap_turn_gen);
                    let should_cancel = was_active || detached_wait_active;
                    let has_live = sess.live.is_some();
                    // When the foreground session has already soft-yielded to `Idle` while
                    // detached background tasks continue running, `prompt.cancel` (`!include_detached_waiter`)
                    // must NOT tear down `detached_bg_wait_gen`, take the detached waiter's cancel
                    // handle, or issue upstream `session/cancel` (`TD-002a`).
                    let (mut compact_tx, turn_tx) = if should_cancel {
                        sess.replaying_load = false;
                        sess.foreground_yield_tx = None;
                        sess.detached_bg_wait_gen = None;
                        sess.pending_compaction = None;
                        sess.mid_turn_auto_compact_streak = 0;
                        (
                            sess.active_compaction_cancel.take(),
                            sess.active_turn_cancel.take(),
                        )
                    } else {
                        (None, None)
                    };
                    // If compaction was pre-reserved before `execute_session_compaction` started
                    // (`!sess.compaction_started`), release `compacting` and `active_compaction_gen`
                    // immediately and notify its channel in-place (clearing `compact_tx`) so the
                    // stale task observes the generation mismatch and exits without falsely
                    // suppressing the cancel safety watchdog or arming a spurious watchdog/flag on
                    // an already-Idle session. Also settle any deferred mid-turn auto-compaction
                    // parent target cleanly as `cancelled` so callbacks are never stranded.
                    let mut pre_reserved_compact_child = None;
                    if sess.compacting && !sess.compaction_started {
                        if let Some(tx) = compact_tx.take() {
                            let _ = tx.send(CompactionInterrupt::UserCancelled);
                        }
                        sess.compacting = false;
                        sess.compaction_started = false;
                        sess.compaction_interrupted = None;
                        sess.active_compaction_gen = None;
                        pre_reserved_compact_child = self.take_child_completed_event(
                            sess,
                            ChildCompletionStatus::Cancelled,
                            Some("Turn cancelled."),
                            &now_rfc3339(),
                        );
                        ops.push(TranscriptDeltaOp::UsageUpdate {
                            usage: sess.state.usage.clone(),
                        });
                    } else if sess.compacting {
                        // Latch explicit user cancellation synchronously under `sessions` BEFORE
                        // awaiting `client.cancel(&acp_sid)`, so an upstream `-32800` or `Ok`
                        // compaction response racing `client.cancel().await` cannot settle without
                        // observing cancellation or resurrect auto-continue.
                        sess.compaction_interrupted = Some(CompactionInterrupt::UserCancelled);
                    }
                    let still_active_after_release = sess.compacting
                        || sess.state.usage.compaction_in_progress
                        || matches!(
                            sess.state.header.status,
                            SessionStatus::Running
                                | SessionStatus::Connecting
                                | SessionStatus::NeedsPermission
                        );
                    if still_active_after_release && turn_tx.is_none() && compact_tx.is_none() {
                        // Guard against a `FailOpen` `before_prompt` hook returning `Continue`
                        // after user cancellation on a hot session (`has_live == true`).
                        sess.cancel_before_turn_start = true;
                    }
                    // Explicit user Stop clears any pending steer buffer and pauses the FIFO queue.
                    if sess.steer_phase != SteerPhase::Idle || !sess.steer_buffer.is_empty() {
                        sess.steer_buffer.clear();
                        sess.steer_phase = SteerPhase::Idle;
                        ops.push(sess.steer_state_update_op());
                    }
                    if !sess.queued_prompts.is_empty() {
                        sess.is_queue_paused = true;
                        sess.queue_pause_reason = Some("cancelled".to_string());
                        ops.push(sess.queue_replace_op());
                    }
                    // Drain pending approvals atomically under `sessions -> approvals` ONLY when
                    // the session remains active so a redundant idle `prompt.cancel` (or pure
                    // pre-reserved compaction release on an Idle session) cannot race and cancel
                    // an approval belonging to a newly started turn.
                    let drained = if still_active_after_release {
                        self.drain_approvals_for_interrupt_under_sessions_lock(
                            session_id, sess, &mut ops,
                        )
                        .await
                    } else {
                        Vec::new()
                    };
                    if !ops.is_empty() {
                        self.push_ops_and_maybe_flush(sess, ops);
                        if let Some(batch) = sess.coalescer.flush(session_id, sess.state.next_seq())
                        {
                            sess.delta_ring.push(batch.clone());
                            self.emit_delta(batch);
                        }
                    }
                    let (client_opt, acp_sid_opt) =
                        if still_active_after_release || detached_wait_active {
                            (
                                sess.live.as_ref().map(|l| l.client.clone()),
                                sess.state.acp_session_id.clone(),
                            )
                        } else {
                            (None, None)
                        };
                    let res = (
                        client_opt,
                        acp_sid_opt,
                        compact_tx,
                        turn_tx,
                        still_active_after_release && was_active,
                        detached_wait_active,
                        snap_turn_gen,
                        snap_compact_gen,
                        has_live,
                        drained,
                    );
                    if let Some(ev) = pre_reserved_compact_child {
                        self.emit_and_deliver_child_completed_locked(&mut map, ev);
                    }
                    res
                }
                None => (
                    None,
                    None,
                    None,
                    None,
                    false,
                    false,
                    0,
                    0,
                    false,
                    Vec::new(),
                ),
            }
        };
        if !drained_approvals.is_empty() {
            self.finish_cancelled_approvals(drained_approvals).await;
        }
        if was_active {
            self.cancel_pending_hooks_for_session(session_id).await;
        }
        let cancel_grace = self.inner.config.runtime.timeouts.cancel_grace;
        if let (Some(client), Some(acp_sid)) = (client_opt, acp_sid_opt) {
            let _ = tokio::time::timeout(cancel_grace, client.cancel(&acp_sid)).await;
        }
        let mut delivered_to_waiter = false;
        if let Some(tx) = compact_cancel_tx {
            if tx.send(CompactionInterrupt::UserCancelled).is_ok() {
                delivered_to_waiter = true;
            }
        }
        if let Some(tx) = turn_cancel_tx {
            if tx.send(TurnInterrupt::UserCancelled).is_ok() {
                delivered_to_waiter = true;
            }
        }
        // Universal Cancel Safety Watchdog: if the session is in any active state
        // (`Running` / `Connecting` / `NeedsPermission` / `compacting`) without an active
        // waiter listening to the cancel channel (e.g. reactive wakeup, repeated cancel click,
        // or orphaned running state), guarantee bounded settlement to `Idle` (`Cancelled`).
        if was_active && !delivered_to_waiter {
            if !has_live {
                self.force_settle_cancelled_if_unchanged(
                    session_id,
                    snap_turn_gen,
                    snap_compact_gen,
                )
                .await;
            } else {
                let engine = self.clone();
                let sid = session_id.to_string();
                tokio::spawn(async move {
                    tokio::time::sleep(cancel_grace).await;
                    engine
                        .force_settle_cancelled_if_unchanged(&sid, snap_turn_gen, snap_compact_gen)
                        .await;
                });
            }
        } else if detached_wait_active && !delivered_to_waiter {
            let child_completed = {
                let mut map = self.inner.sessions.lock().await;
                map.get_mut(session_id).and_then(|sess| {
                    if sess.active_turn_gen != snap_turn_gen {
                        return None;
                    }
                    let now = now_rfc3339();
                    self.take_child_completed_event(
                        sess,
                        ChildCompletionStatus::Cancelled,
                        Some("Background child session cancelled."),
                        &now,
                    )
                })
            };
            if let Some(ev) = child_completed {
                self.emit_and_deliver_child_completed(ev).await;
            }
        }
    }

    /// Universal Cancel Safety Watchdog settlement: if the session is still stuck in any active
    /// state with the exact same turn and compaction generations after `cancel_grace`, detach and
    /// tear down the wedged live handle and force-settle all open entries back to `Idle`.
    pub(super) async fn force_settle_cancelled_if_unchanged(
        &self,
        session_id: &str,
        snap_turn_gen: u64,
        snap_compact_gen: u64,
    ) {
        self.force_settle_cancelled_if_unchanged_inner(
            session_id,
            snap_turn_gen,
            snap_compact_gen,
            false,
        )
        .await;
    }

    async fn force_settle_cancelled_if_unchanged_inner(
        &self,
        session_id: &str,
        snap_turn_gen: u64,
        snap_compact_gen: u64,
        dispatch_steered: bool,
    ) {
        let settled = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(session_id) else {
                return;
            };
            if sess.active_turn_gen != snap_turn_gen || sess.compaction_gen != snap_compact_gen {
                return;
            }
            let still_active = sess.compacting
                || sess.state.usage.compaction_in_progress
                || matches!(
                    sess.state.header.status,
                    SessionStatus::Running
                        | SessionStatus::Connecting
                        | SessionStatus::NeedsPermission
                );
            if !still_active {
                return;
            }
            // Detach live handle FIRST so closing/killing the child cannot race via `PeerEvent::Closed`
            // and any concurrent `register_and_emit_approval` sees `active_conn_id == None`.
            let live = sess.detach_live();
            sess.state.acp_session_id = None;
            sess.state.header.has_pending_permission = false;
            sess.state.header.has_pending_question = false;
            // Signal any cancel senders that registered between watchdog arming and firing so
            // waiters abort promptly as `AlreadySettledExternally` rather than seeing dropped senders.
            if let Some(tx) = sess.active_compaction_cancel.take() {
                let _ = tx.send(CompactionInterrupt::Disconnected);
            }
            if let Some(tx) = sess.active_turn_cancel.take() {
                let _ = tx.send(TurnInterrupt::Disconnected);
            }
            // Bump turn generation so any lingering task that raced with this watchdog cannot
            // clobber a newly started turn or overwrite settled `Idle` state.
            sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
            sess.cancel_before_turn_start = false;

            sess.compacting = false;
            sess.compaction_started = false;
            sess.compaction_interrupted = None;
            sess.active_compaction_gen = None;
            sess.foreground_yield_tx = None;
            sess.detached_bg_wait_gen = None;
            sess.pending_compaction = None;
            sess.mid_turn_auto_compact_streak = 0;
            sess.telemetry.reset();

            let now = now_rfc3339();
            let cancel_res = SessionPromptResult {
                stop_reason: StopReason::Cancelled,
                usage: None,
                meta: None,
            };
            let child_completed = self.take_child_completed_event(
                sess,
                ChildCompletionStatus::Cancelled,
                Some("Turn cancelled."),
                &now,
            );
            let mut ops = sess.state.apply_turn_result(&cancel_res, &now, None);
            let _ = sess.semantic.on_agent_disconnected();
            if sess.semantic.take_background_dirty() {
                ops.push(sess.background_tasks_replace_op());
            }
            let mut usage_dirty = false;
            if sess.state.usage.compaction_in_progress {
                sess.state.usage.compaction_in_progress = false;
                usage_dirty = true;
            }
            if sess.state.usage.live_tps.take().is_some() {
                usage_dirty = true;
            }
            if usage_dirty {
                ops.push(TranscriptDeltaOp::UsageUpdate {
                    usage: sess.state.usage.clone(),
                });
            }
            let (steered_next, steered_fx) = if dispatch_steered && !sess.steer_buffer.is_empty() {
                let steered = sess.steer_buffer.pop_front();
                sess.steer_phase = SteerPhase::Idle;
                ops.push(sess.steer_state_update_op());
                match steered {
                    Some(s) => match self.reserve_turn_on_session(sess, &s) {
                        Some((gen, fx)) => (Some((s, gen)), Some(fx)),
                        None => {
                            sess.steer_buffer.push_front(s);
                            ops.push(sess.steer_state_update_op());
                            (None, None)
                        }
                    },
                    None => (None, None),
                }
            } else {
                if sess.steer_phase != SteerPhase::Idle || !sess.steer_buffer.is_empty() {
                    sess.steer_buffer.clear();
                    sess.steer_phase = SteerPhase::Idle;
                    ops.push(sess.steer_state_update_op());
                }
                if !sess.queued_prompts.is_empty() && !sess.is_queue_paused {
                    sess.is_queue_paused = true;
                    sess.queue_pause_reason = Some("cancelled".to_string());
                    ops.push(sess.queue_replace_op());
                }
                (None, None)
            };
            self.emit_ops_immediately(session_id, sess, ops);
            // Settle prior turn's child_completed BEFORE registering any steered next turn
            // so local parent `backgroundTasks` transitions strictly in causal order.
            if let Some(ev) = child_completed {
                self.emit_and_deliver_child_completed_locked(&mut map, ev);
            }
            if let Some(fx) = steered_fx {
                self.apply_reserved_turn_effects_locked(&mut map, session_id, fx);
            }
            // Drain approvals atomically under the canonical `sessions -> approvals` lock order
            // so a follow-up turn starting immediately after settlement never has its approval
            // cancelled by this watchdog teardown.
            let drained_approvals = self
                .drain_pending_approvals_under_sessions_lock(session_id)
                .await;
            (
                self.track_detached_live(live),
                steered_next,
                drained_approvals,
            )
        };
        if !settled.2.is_empty() {
            self.finish_cancelled_approvals(settled.2).await;
        }
        self.cancel_pending_hooks_for_session(session_id).await;
        settled.0.finish().await;
        if let Some((steered, reserved_gen)) = settled.1 {
            let engine = self.clone();
            let sid = session_id.to_string();
            tokio::spawn(async move {
                engine.run_prompt_turn(sid, steered, reserved_gen).await;
            });
        }
    }

    pub(super) async fn handle_prompt_queue_control(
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

    pub(super) async fn handle_send_to_session(&self, corr_id: String, req: SendToSessionRequest) {
        let max_depth = self.inner.config.runtime.limits.max_delegation_depth;
        if req.delegation_chain.len() >= max_depth {
            self.emit_error(
                corr_id,
                "max_depth_exceeded",
                format!("maximum delegation depth ({max_depth}) exceeded"),
            );
            return;
        }
        if let Some(target_sid) = &req.session_id {
            if req.delegation_chain.iter().any(|id| id == target_sid) {
                self.emit_error(
                    corr_id,
                    "cycle_detected",
                    format!("cross-session cycle detected for \"{target_sid}\""),
                );
                return;
            }
        }

        let target_session_id = if let Some(sid) = req.session_id.filter(|s| !s.trim().is_empty()) {
            sid
        } else {
            let sid = format!("sess_{}", Uuid::new_v4().simple());
            let default_agent = {
                let manifests = self.inner.manifests.lock().await;
                manifests
                    .first()
                    .map(|m| m.id.clone())
                    .unwrap_or_else(|| "agy".to_string())
            };
            let agent_id = req
                .agent_id
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(default_agent);
            let caller_sid = req
                .caller_session_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let caller_is_local = req
                .caller_node_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map_or(true, |n| n == self.inner.config.node_id);
            let (caller_bypass, caller_mcp_servers, caller_hook_subscriptions) = if caller_is_local
            {
                match caller_sid {
                    Some(cid) => self
                        .inner
                        .sessions
                        .lock()
                        .await
                        .get(cid)
                        .map(|s| {
                            (
                                Some(s.bypass_permissions),
                                Some(s.mcp_servers.clone()),
                                Some(s.hook_subscriptions.clone()),
                            )
                        })
                        .unwrap_or((None, None, None)),
                    None => (None, None, None),
                }
            } else {
                (None, None, None)
            };
            let caller_session_is_scoped = caller_sid.is_some() && caller_is_local;
            let effective_bypass = match crate::mcp::resolve_session_bypass_permissions(
                req.bypass_permissions,
                caller_bypass,
                caller_session_is_scoped,
                true,
            ) {
                Ok(val) => val,
                Err(err) => {
                    self.emit_error(corr_id, "permission_escalation_denied", err.to_string());
                    return;
                }
            };
            let effective_mcp_servers = req
                .mcp_servers
                .unwrap_or_else(|| caller_mcp_servers.unwrap_or_default());
            let effective_hook_subscriptions = req
                .hook_subscriptions
                .unwrap_or_else(|| caller_hook_subscriptions.unwrap_or_default());
            let explicit_title = req
                .title
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            let title = explicit_title
                .clone()
                .unwrap_or_else(|| "Delegated Session".to_string());
            let mut state = SessionState::new(
                sid.clone(),
                Some(self.inner.config.node_id.clone()),
                req.project_id,
                req.workspace_path.unwrap_or_default(),
                agent_id,
                title,
                &now_rfc3339(),
            );
            state.header.parent_session_id = caller_sid.map(str::to_string);
            if let Some(custom) =
                explicit_title.filter(|t| !crate::reducer::is_placeholder_title(t))
            {
                state.header.custom_title = Some(custom);
            }
            if effective_bypass {
                state.header.current_mode_id = Some(
                    self.inner
                        .config
                        .host_policy
                        .bypass_permissions_mode_id
                        .clone(),
                );
            }
            let mut managed = ManagedSession::new(
                state,
                self.inner.config.coalesce_window_ms,
                effective_mcp_servers,
                None,
                BTreeMap::new(),
                effective_bypass,
            );
            managed.hook_subscriptions = effective_hook_subscriptions;
            managed.parent_node_id = req
                .caller_node_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            managed.notify_parent_on_complete = req.notify_parent_on_complete;
            self.inner
                .sessions
                .lock()
                .await
                .insert(sid.clone(), managed);
            self.emit(self.build_incremental_inventory_envelope().await);
            sid
        };

        let depth = (req.delegation_chain.len() as u32) + 1;
        let caller_node = req.caller_node_id.clone();
        let wait_for_turn = req.wait_for_turn;
        let engine = self.clone();
        let sid_clone = target_session_id.clone();
        let item = QueuedPrompt {
            id: format!("q_{}", Uuid::new_v4().simple()),
            prompt: req.prompt,
            blocks: Vec::new(),
            attachments: Vec::new(),
            invoked_skill_label: None,
            compat_notice: None,
            workflow_mode_name: None,
            sender_device_name: None,
            source_node_id: req.caller_node_id,
            source_session_id: req.caller_session_id,
            source_session_title: None,
            delegation_depth: Some(depth),
            delegation_chain: req.delegation_chain,
            notify_parent_on_complete: Some(req.notify_parent_on_complete),
            is_child_completion_notification: false,
            is_compaction_auto_continue: false,
            child_completion_entry_id: None,
            config_overrides: BTreeMap::new(),
            restore_config_after_turn: BTreeMap::new(),
            created_at: now_rfc3339(),
            suppress_user_entry: false,
            before_prompt_evaluated: false,
        };

        enum SendToSessionAction {
            NotFound,
            Busy,
            Queued,
            DispatchNow(u64),
        }
        let dispatch_action = {
            let mut map = self.inner.sessions.lock().await;
            if !map.contains_key(&target_session_id) {
                SendToSessionAction::NotFound
            } else if let Some(gen) =
                self.reserve_turn_for_item_locked(&mut map, &target_session_id, &item)
            {
                SendToSessionAction::DispatchNow(gen)
            } else if wait_for_turn {
                SendToSessionAction::Busy
            } else {
                let sess = map.get_mut(&target_session_id).expect("checked above");
                sess.queued_prompts.push_back(item.clone());
                sess.state.header.queued_prompt_count = sess.queued_prompts.len() as u32;
                let qop = sess.queue_replace_op();
                self.push_ops_and_maybe_flush(sess, vec![qop]);
                SendToSessionAction::Queued
            }
        };
        let reserved_gen = match dispatch_action {
            SendToSessionAction::NotFound => {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{target_session_id}\" not found"),
                );
                return;
            }
            SendToSessionAction::Busy => {
                self.emit_error(
                    corr_id,
                    "session_busy",
                    format!(
                        "session \"{target_session_id}\" is busy; cannot waitForTurn right now"
                    ),
                );
                return;
            }
            SendToSessionAction::Queued => {
                self.emit_ack(corr_id, Some(target_session_id), None);
                return;
            }
            SendToSessionAction::DispatchNow(gen) => gen,
        };

        if wait_for_turn {
            tokio::spawn(async move {
                engine
                    .run_prompt_turn(sid_clone.clone(), item, reserved_gen)
                    .await;
                let last_text = {
                    let map = engine.inner.sessions.lock().await;
                    map.get(&sid_clone).and_then(|s| {
                        s.state.entries.iter().rev().find_map(|e| match e {
                            TranscriptEntry::AssistantMessage { text, .. } => Some(text.clone()),
                            _ => None,
                        })
                    })
                };
                let mut res_env = Envelope::new(
                    new_msg_id(),
                    "orchestration.send_to_session.result",
                    now_rfc3339(),
                    json!({
                        "ok": true,
                        "sessionId": sid_clone,
                        "assistantText": last_text.unwrap_or_default(),
                    }),
                );
                res_env.node_id = caller_node.or_else(|| Some(engine.inner.config.node_id.clone()));
                res_env.correlation_id = Some(corr_id);
                engine.emit(res_env);
            });
        } else {
            self.emit_ack(corr_id, Some(target_session_id.clone()), None);
            tokio::spawn(async move {
                engine.run_prompt_turn(sid_clone, item, reserved_gen).await;
            });
        }
    }

    pub(super) fn run_prompt_turn(
        &self,
        session_id: String,
        initial_item: QueuedPrompt,
        initial_gen: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let mut next_item: Option<(QueuedPrompt, u64)> = Some((initial_item, initial_gen));

            while let Some((mut item, reserved_gen)) = next_item.take() {
                // Verify ownership against the exact generation stamped by
                // `try_reserve_turn_status` BEFORE arming `TurnGuard` or invoking `before_prompt`,
                // preventing a cancelled/disconnected pre-spawn turn from hijacking a newer turn.
                enum PreHookCheck {
                    Proceed,
                    CancelBeforeStart,
                    Superseded,
                }
                let pre_hook_check = {
                    let map = self.inner.sessions.lock().await;
                    match map.get(&session_id) {
                        Some(sess) if sess.active_turn_gen == reserved_gen => {
                            if sess.cancel_before_turn_start {
                                PreHookCheck::CancelBeforeStart
                            } else {
                                PreHookCheck::Proceed
                            }
                        }
                        _ => PreHookCheck::Superseded,
                    }
                };
                if matches!(pre_hook_check, PreHookCheck::Superseded) {
                    return;
                }
                // Arm RAII liveness guard immediately with `reserved_gen` so even a panic or
                // abort during Step 0 (`before_prompt` hook) settles the reserved status.
                let mut turn_guard = TurnGuard::new(self.clone(), session_id.clone(), reserved_gen);

                // 0. Evaluate opt-in `before_prompt` protocol hook (skipped for internal compaction
                //    continuations, items already evaluated during Tier-1 steer fallback, or turns
                //    already marked cancelled before start).
                if matches!(pre_hook_check, PreHookCheck::Proceed)
                    && !item.suppress_user_entry
                    && !item.before_prompt_evaluated
                {
                    match self
                        .evaluate_before_prompt_hook(&session_id, &item.prompt, &item.blocks)
                        .await
                    {
                        BeforePromptHookOutcome::Continue { prompt, blocks } => {
                            apply_before_prompt_rewrite(&mut item, prompt, blocks);
                            item.before_prompt_evaluated = true;
                        }
                        BeforePromptHookOutcome::Reject { reason } => {
                            let (steered_next, scheduled_compaction, drained_approvals) = {
                                let mut map = self.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    if sess.active_turn_gen != reserved_gen {
                                        drop(map);
                                        turn_guard.disarm();
                                        return;
                                    }
                                    sess.cancel_before_turn_start = false;
                                    sess.state.header.has_pending_permission = false;
                                    sess.state.header.has_pending_question = false;
                                    let pending_compact = sess.pending_compaction.take();
                                    let now = now_rfc3339();
                                    let detail = format!("Prompt blocked by hook: {reason}");
                                    let child_completed = self.take_child_completed_event(
                                        sess,
                                        ChildCompletionStatus::Failed,
                                        Some(&detail),
                                        &now,
                                    );
                                    sess.state.header.status = SessionStatus::Idle;
                                    sess.state.header.activity_state = AgentActivityState::Idle;
                                    sess.state.header.updated_at = Some(now);
                                    let mut ops = vec![TranscriptDeltaOp::StatusUpdate {
                                        status: SessionStatus::Idle,
                                        activity_state: AgentActivityState::Idle,
                                        detail: Some(detail),
                                        last_stop_reason: None,
                                    }];
                                    let mut popped = if !sess.steer_buffer.is_empty() {
                                        let s = sess.steer_buffer.pop_front();
                                        sess.steer_phase = SteerPhase::Idle;
                                        ops.push(sess.steer_state_update_op());
                                        s
                                    } else {
                                        if sess.steer_phase != SteerPhase::Idle {
                                            sess.steer_phase = SteerPhase::Idle;
                                            ops.push(sess.steer_state_update_op());
                                        }
                                        None
                                    };
                                    let scheduled_compaction = pending_compact.and_then(|pc| {
                                        if pc.cancelling
                                            && !sess.compacting
                                            && (popped.is_none()
                                                || pc.trigger
                                                    == crate::acp::CompactionTrigger::Manual)
                                        {
                                            if let Some(steered) = popped.take() {
                                                sess.steer_buffer.push_front(steered);
                                                ops.push(sess.steer_state_update_op());
                                            }
                                            try_reserve_compaction(sess)
                                                .map(|reservation| (pc, reservation))
                                        } else {
                                            None
                                        }
                                    });
                                    let (steered, steered_fx) = match popped {
                                        Some(item_s) => {
                                            match self.reserve_turn_on_session(sess, &item_s) {
                                                Some((next_gen, fx)) => {
                                                    (Some((item_s, next_gen)), Some(fx))
                                                }
                                                None => {
                                                    sess.steer_buffer.push_front(item_s);
                                                    ops.push(sess.steer_state_update_op());
                                                    if scheduled_compaction.is_none() {
                                                        sess.active_turn_gen =
                                                            sess.active_turn_gen.wrapping_add(1);
                                                    }
                                                    (None, None)
                                                }
                                            }
                                        }
                                        None => {
                                            if scheduled_compaction.is_none() {
                                                sess.active_turn_gen =
                                                    sess.active_turn_gen.wrapping_add(1);
                                            }
                                            (None, None)
                                        }
                                    };
                                    if steered.is_none()
                                        && scheduled_compaction.is_none()
                                        && !sess.queued_prompts.is_empty()
                                        && !sess.is_queue_paused
                                    {
                                        sess.is_queue_paused = true;
                                        sess.queue_pause_reason = Some("error".to_string());
                                        ops.push(sess.queue_replace_op());
                                    }
                                    self.emit_ops_immediately(&session_id, sess, ops);
                                    if let Some(ev) = child_completed {
                                        self.emit_and_deliver_child_completed_locked(&mut map, ev);
                                    }
                                    if let Some(fx) = steered_fx {
                                        self.apply_reserved_turn_effects_locked(
                                            &mut map,
                                            &session_id,
                                            fx,
                                        );
                                    }
                                    let drained = self
                                        .drain_pending_approvals_under_sessions_lock(&session_id)
                                        .await;
                                    (steered, scheduled_compaction, drained)
                                } else {
                                    (None, None, Vec::new())
                                }
                            };
                            turn_guard.disarm();
                            if !drained_approvals.is_empty() {
                                self.finish_cancelled_approvals(drained_approvals).await;
                            }
                            let mut next_after = steered_next;
                            if let Some((pc, reservation)) = scheduled_compaction {
                                if matches!(
                                    self.execute_session_compaction(
                                        &session_id,
                                        pc.instructions,
                                        pc.trigger,
                                        false,
                                        Some(reservation),
                                    )
                                    .await,
                                    CompactionExit::PopNext
                                ) && next_after.is_none()
                                {
                                    next_after = self.pop_next_after_compaction(&session_id).await;
                                }
                            }
                            if let Some(steered) = next_after {
                                next_item = Some(steered);
                                continue;
                            }
                            return;
                        }
                    }
                }

                // 1. Apply user prompt into state, register out-of-band turn cancel handle,
                //    and emit delta.
                let (my_gen, mut turn_cancel_rx, exclude_handoff_entry_id) = {
                    let mut map = self.inner.sessions.lock().await;
                    let Some(sess) = map.get_mut(&session_id) else {
                        drop(map);
                        turn_guard.disarm();
                        return;
                    };
                    if sess.active_turn_gen != reserved_gen {
                        drop(map);
                        turn_guard.disarm();
                        return;
                    }
                    // If `prompt.cancel` or `session.disconnect` settled this reserved turn while
                    // `before_prompt` hook was awaiting a Host RPC, exit cleanly instead of
                    // resurrecting a cancelled prompt (including `FailOpen` hooks on hot sessions),
                    // while still draining any Tier-2 `Steer` that raced into `steer_buffer`
                    // before Step 1 acquired the lock.
                    if sess.cancel_before_turn_start {
                        sess.cancel_before_turn_start = false;
                        sess.pending_compaction = None;
                        sess.state.header.has_pending_permission = false;
                        sess.state.header.has_pending_question = false;
                        let now = now_rfc3339();
                        let child_completed = self.take_child_completed_event(
                            sess,
                            ChildCompletionStatus::Cancelled,
                            Some("Turn cancelled before start."),
                            &now,
                        );
                        let cancel_res = SessionPromptResult {
                            stop_reason: StopReason::Cancelled,
                            usage: None,
                            meta: None,
                        };
                        let mut ops = sess.state.apply_turn_result(&cancel_res, &now, None);
                        let (steered, steered_fx) = if !sess.steer_buffer.is_empty() {
                            let s = sess.steer_buffer.pop_front();
                            sess.steer_phase = SteerPhase::Idle;
                            ops.push(sess.steer_state_update_op());
                            match s {
                                Some(item_s) => match self.reserve_turn_on_session(sess, &item_s) {
                                    Some((next_gen, fx)) => (Some((item_s, next_gen)), Some(fx)),
                                    None => {
                                        sess.steer_buffer.push_front(item_s);
                                        ops.push(sess.steer_state_update_op());
                                        sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
                                        (None, None)
                                    }
                                },
                                None => {
                                    sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
                                    (None, None)
                                }
                            }
                        } else {
                            if sess.steer_phase != SteerPhase::Idle {
                                sess.steer_phase = SteerPhase::Idle;
                                ops.push(sess.steer_state_update_op());
                            }
                            sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
                            (None, None)
                        };
                        self.emit_ops_immediately(&session_id, sess, ops);
                        if let Some(ev) = child_completed {
                            self.emit_and_deliver_child_completed_locked(&mut map, ev);
                        }
                        if let Some(fx) = steered_fx {
                            self.apply_reserved_turn_effects_locked(&mut map, &session_id, fx);
                        }
                        let drained = self
                            .drain_pending_approvals_under_sessions_lock(&session_id)
                            .await;
                        drop(map);
                        turn_guard.disarm();
                        if !drained.is_empty() {
                            self.finish_cancelled_approvals(drained).await;
                        }
                        if let Some(next_steered) = steered {
                            next_item = Some(next_steered);
                            continue;
                        }
                        return;
                    }
                    if !matches!(
                        sess.state.header.status,
                        SessionStatus::Connecting
                            | SessionStatus::Running
                            | SessionStatus::NeedsPermission
                    ) {
                        drop(map);
                        turn_guard.disarm();
                        return;
                    }
                    let g = reserved_gen;
                    let (cancel_tx, cancel_rx) = oneshot::channel();
                    sess.active_turn_cancel = Some(cancel_tx);
                    sess.detached_bg_wait_gen = None;
                    sess.foreground_yield_tx = None;
                    sess.last_step_turn_usage = None;
                    sess.semantic.on_turn_started();
                    let (ops, exclude_handoff_entry_id) = if item.suppress_user_entry {
                        sess.state.clear_turn_completed_assistant_id();
                        let exclude_id = if item.is_child_completion_notification {
                            item.child_completion_entry_id.clone().or_else(|| {
                                let target_child_id = item.source_session_id.as_deref();
                                sess.state.entries.iter().rev().find_map(|e| match e {
                                    TranscriptEntry::ChildCompletion {
                                        id,
                                        child_session_id,
                                        branch_id: None,
                                        detached: false,
                                        ..
                                    } if target_child_id.is_none()
                                        || target_child_id == Some(child_session_id.as_str()) =>
                                    {
                                        Some(id.clone())
                                    }
                                    _ => None,
                                })
                            })
                        } else {
                            None
                        };
                        let next_status = if sess.live.is_some() {
                            SessionStatus::Running
                        } else {
                            SessionStatus::Connecting
                        };
                        sess.state.header.status = next_status;
                        sess.state.header.activity_state = AgentActivityState::Thinking;
                        sess.state.header.updated_at = Some(now_rfc3339());
                        (
                            vec![TranscriptDeltaOp::StatusUpdate {
                                status: next_status,
                                activity_state: AgentActivityState::Thinking,
                                detail: None,
                                last_stop_reason: None,
                            }],
                            exclude_id,
                        )
                    } else {
                        let ops = sess.state.apply_user_prompt_rich(
                            item.prompt.clone(),
                            &now_rfc3339(),
                            false,
                            item.attachments,
                            item.invoked_skill_label,
                            item.compat_notice,
                            item.source_session_id,
                            item.source_session_title,
                            item.delegation_depth,
                            item.sender_device_name,
                        );
                        let appended_user_id = ops.iter().find_map(|op| match op {
                            TranscriptDeltaOp::EntryAppend { entry } => {
                                Some(crate::reducer::entry_id_of(entry).to_string())
                            }
                            _ => None,
                        });
                        (ops, appended_user_id)
                    };
                    self.push_ops_and_maybe_flush(sess, ops);
                    (g, cancel_rx, exclude_handoff_entry_id)
                };

                // 2. Ensure live ACP connection via 3-tier cold resume (interruptible by cancel/close).
                // Scope `connect_fut` so any half-initialized child process drops immediately
                // before `settle_early_turn_interrupt` or `mark_session_error_if_gen` awaits.
                let mut turn_cancel_closed = false;
                enum Step2Outcome {
                    Connected(crate::client::AcpClient, String),
                    Failed(String),
                    AlreadySettled,
                    EarlyInterrupt(TurnInterrupt),
                }
                let step2 = {
                    let connect_fut = self.ensure_connected(
                        &session_id,
                        ConnectOwner::Turn(my_gen),
                        exclude_handoff_entry_id.as_deref(),
                    );
                    tokio::pin!(connect_fut);
                    tokio::select! {
                        res = &mut connect_fut => match res {
                            Ok((client, acp_sid)) => Step2Outcome::Connected(client, acp_sid),
                            Err(err) => Step2Outcome::Failed(err.to_string()),
                        },
                        interrupt = &mut turn_cancel_rx => match interrupt {
                            Ok(TurnInterrupt::PeerClosed | TurnInterrupt::Disconnected) => {
                                Step2Outcome::AlreadySettled
                            }
                            Ok(sig @ (TurnInterrupt::UserCancelled | TurnInterrupt::ForceSteer)) => {
                                Step2Outcome::EarlyInterrupt(sig)
                            }
                            Err(_) => {
                                turn_cancel_closed = true;
                                let superseded = {
                                    let map = self.inner.sessions.lock().await;
                                    map.get(&session_id)
                                        .map_or(true, |s| s.active_turn_gen != my_gen)
                                };
                                if superseded {
                                    Step2Outcome::AlreadySettled
                                } else {
                                    match connect_fut.await {
                                        Ok((client, acp_sid)) => {
                                            Step2Outcome::Connected(client, acp_sid)
                                        }
                                        Err(err) => Step2Outcome::Failed(err.to_string()),
                                    }
                                }
                            }
                        }
                    }
                };
                let (client, acp_sid) = match step2 {
                    Step2Outcome::Connected(client, acp_sid) => (client, acp_sid),
                    Step2Outcome::AlreadySettled => {
                        turn_guard.disarm();
                        return;
                    }
                    Step2Outcome::EarlyInterrupt(sig) => {
                        turn_guard.disarm();
                        if let Some(next_after) = self
                            .settle_early_turn_interrupt(&session_id, my_gen, sig, true)
                            .await
                        {
                            next_item = Some(next_after);
                            continue;
                        }
                        return;
                    }
                    Step2Outcome::Failed(msg) => {
                        {
                            let mut map = self.inner.sessions.lock().await;
                            if let Some(sess) = map.get_mut(&session_id) {
                                if sess.active_turn_gen == my_gen {
                                    sess.active_turn_cancel = None;
                                    sess.replaying_load = false;
                                }
                            }
                        }
                        turn_guard.disarm();
                        self.mark_session_error_if_gen(&session_id, Some(my_gen), msg)
                            .await;
                        return;
                    }
                };

                // 2.5. Apply per-item configOverrides (or staged deferred updates) safely at idle
                // boundary, racing `turn_cancel_rx` so a hung `set_config_option` RPC never delays
                // user cancel / force-steer / disconnect beyond `cancel_grace`.
                let mut cancel_during_config: Option<TurnInterrupt> = None;
                let mut config_interrupted = false;
                if !item.config_overrides.is_empty() {
                    let config_fut = self.apply_config_map_for_turn(
                        &session_id,
                        &client,
                        &acp_sid,
                        &item.config_overrides,
                    );
                    tokio::pin!(config_fut);
                    tokio::select! {
                        _ = &mut config_fut => {}
                        interrupt = &mut turn_cancel_rx, if !turn_cancel_closed => {
                            match interrupt {
                                Ok(sig) => {
                                    turn_cancel_closed = true;
                                    cancel_during_config = Some(sig);
                                    config_interrupted = true;
                                }
                                Err(_) => {
                                    turn_cancel_closed = true;
                                    let superseded = {
                                        let map = self.inner.sessions.lock().await;
                                        map.get(&session_id)
                                            .map_or(true, |s| s.active_turn_gen != my_gen)
                                    };
                                    if superseded {
                                        turn_guard.disarm();
                                        return;
                                    }
                                    config_fut.await;
                                }
                            }
                        }
                    }
                }
                let restore_after_turn = item.restore_config_after_turn.clone();

                // Check if user cancel / peer disconnect arrived during step 2.5 config overrides
                // so we never dispatch a cancelled `session/prompt` onto upstream.
                // Mark `turn_cancel_closed = true` on `Ok` and `TryRecvError::Closed` alike so
                // Step 3 never re-polls a completed `oneshot::Receiver`.
                let pending_interrupt = match cancel_during_config {
                    Some(sig) => {
                        turn_cancel_closed = true;
                        Some(sig)
                    }
                    None if turn_cancel_closed => None,
                    None => match turn_cancel_rx.try_recv() {
                        Ok(sig) => {
                            turn_cancel_closed = true;
                            Some(sig)
                        }
                        Err(oneshot::error::TryRecvError::Closed) => {
                            turn_cancel_closed = true;
                            None
                        }
                        Err(oneshot::error::TryRecvError::Empty) => None,
                    },
                };
                if let Some(interrupt) = pending_interrupt {
                    match interrupt {
                        TurnInterrupt::PeerClosed | TurnInterrupt::Disconnected => {
                            turn_guard.disarm();
                            return;
                        }
                        sig @ (TurnInterrupt::UserCancelled | TurnInterrupt::ForceSteer) => {
                            turn_guard.disarm();
                            if let Some(next_after) = self
                                .settle_early_turn_interrupt(
                                    &session_id,
                                    my_gen,
                                    sig,
                                    config_interrupted,
                                )
                                .await
                            {
                                next_item = Some(next_after);
                                continue;
                            }
                            return;
                        }
                    }
                }

                // 3. Check for preemption during `Connecting` BEFORE consuming
                //    `pending_handoff_context` so a preempted turn never drops the handoff
                //    preamble for the steered prompt.
                enum PreConnectCheck {
                    Superseded,
                    Preempted(Box<QueuedPrompt>, u64, Option<ChildCompletedEvent>),
                    Proceed(Option<String>),
                }
                let pre_connect = {
                    let mut map = self.inner.sessions.lock().await;
                    match map.get_mut(&session_id) {
                        None => PreConnectCheck::Superseded,
                        Some(sess) if sess.active_turn_gen != my_gen => PreConnectCheck::Superseded,
                        Some(sess)
                            if sess.steer_phase == SteerPhase::Cancelling
                                && !sess.steer_buffer.is_empty() =>
                        {
                            let steered = sess.steer_buffer.pop_front();
                            sess.steer_phase = SteerPhase::Idle;
                            sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
                            let next_gen = sess.active_turn_gen;
                            sess.active_turn_cancel = None;
                            sess.foreground_yield_tx = None;
                            sess.detached_bg_wait_gen = None;
                            sess.cancel_before_turn_start = false;
                            let sop = sess.steer_state_update_op();
                            self.push_ops_and_maybe_flush(sess, vec![sop]);
                            match steered {
                                Some(s) => {
                                    let preempted_ev = self.take_child_completed_event(
                                        sess,
                                        ChildCompletionStatus::Cancelled,
                                        Some("Turn cancelled."),
                                        &now_rfc3339(),
                                    );
                                    PreConnectCheck::Preempted(Box::new(s), next_gen, preempted_ev)
                                }
                                None => {
                                    PreConnectCheck::Proceed(sess.pending_handoff_context.take())
                                }
                            }
                        }
                        Some(sess) => PreConnectCheck::Proceed(sess.pending_handoff_context.take()),
                    }
                };
                let handoff_prefix = match pre_connect {
                    PreConnectCheck::Superseded => {
                        turn_guard.disarm();
                        return;
                    }
                    PreConnectCheck::Preempted(steered_item, next_gen, preempted_ev) => {
                        turn_guard.disarm();
                        if let Some(ev) = preempted_ev {
                            self.emit_and_deliver_child_completed(ev).await;
                        }
                        next_item = Some((*steered_item, next_gen));
                        continue;
                    }
                    PreConnectCheck::Proceed(prefix) => prefix,
                };
                let mut prompt_blocks = if item.blocks.is_empty() {
                    vec![ContentBlock::Text { text: item.prompt }]
                } else {
                    item.blocks
                };
                if let Some(prefix) = handoff_prefix.filter(|p| !p.trim().is_empty()) {
                    if let Some(ContentBlock::Text { text }) = prompt_blocks
                        .iter_mut()
                        .find(|b| matches!(b, ContentBlock::Text { .. }))
                    {
                        *text = format!("{prefix}\n\n{text}");
                    } else {
                        prompt_blocks.insert(0, ContentBlock::Text { text: prefix });
                    }
                }

                let yield_rx = {
                    let mut map = self.inner.sessions.lock().await;
                    let Some(sess) = map.get_mut(&session_id) else {
                        turn_guard.disarm();
                        return;
                    };
                    if sess.active_turn_gen != my_gen {
                        turn_guard.disarm();
                        return;
                    }
                    if sess.state.header.status == SessionStatus::Connecting {
                        sess.state.header.status = SessionStatus::Running;
                        sess.state.header.activity_state = AgentActivityState::Thinking;
                        self.push_ops_and_maybe_flush(
                            sess,
                            vec![TranscriptDeltaOp::StatusUpdate {
                                status: SessionStatus::Running,
                                activity_state: AgentActivityState::Thinking,
                                detail: None,
                                last_stop_reason: None,
                            }],
                        );
                    }
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    sess.foreground_yield_tx = Some(tx);
                    rx
                };

                let turn_start = Instant::now();
                {
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(&session_id) {
                        sess.telemetry.on_turn_start(turn_start);
                    }
                }
                let prompt_client = client.clone();
                let prompt_sid = acp_sid.clone();
                let mut prompt_task =
                    tokio::spawn(
                        async move { prompt_client.prompt(&prompt_sid, prompt_blocks).await },
                    );
                let turn_timeout_opt = self.inner.config.runtime.timeouts.prompt_turn;
                let cancel_grace = self.inner.config.runtime.timeouts.cancel_grace;
                let turn_timeout_fut = async move {
                    match turn_timeout_opt {
                        Some(dur) => tokio::time::sleep(dur).await,
                        None => std::future::pending::<()>().await,
                    }
                };
                tokio::pin!(turn_timeout_fut);
                let yield_fut = async move {
                    if yield_rx.await.is_err() {
                        std::future::pending::<()>().await;
                    }
                };
                tokio::pin!(yield_fut);

                enum PromptSelect {
                    Completed {
                        res: crate::error::Result<SessionPromptResult>,
                        forced_disconnect: bool,
                    },
                    YieldedToBackground(
                        tokio::task::JoinHandle<crate::error::Result<SessionPromptResult>>,
                    ),
                    AlreadySettledExternally,
                }

                let select_outcome = tokio::select! {
                    join_res = &mut prompt_task => {
                        let res = match join_res {
                            Ok(r) => r,
                            Err(err) => Err(AcpdError::Protocol(format!("prompt task aborted: {err}"))),
                        };
                        PromptSelect::Completed { res, forced_disconnect: false }
                    }
                    _ = &mut yield_fut => PromptSelect::YieldedToBackground(prompt_task),
                    _ = &mut turn_timeout_fut => {
                        let detached = self.detach_live_handle_if_gen(&session_id, my_gen).await;
                        prompt_task.abort();
                        detached.finish().await;
                        PromptSelect::Completed {
                            res: Err(AcpdError::Timeout(
                                "prompt turn exceeded configured timeout budget".to_string(),
                            )),
                            forced_disconnect: true,
                        }
                    }
                    interrupt = &mut turn_cancel_rx, if !turn_cancel_closed => {
                        match interrupt {
                            Ok(TurnInterrupt::PeerClosed | TurnInterrupt::Disconnected) => {
                                prompt_task.abort();
                                PromptSelect::AlreadySettledExternally
                            }
                            Ok(TurnInterrupt::UserCancelled | TurnInterrupt::ForceSteer) => {
                                match tokio::time::timeout(cancel_grace, &mut prompt_task).await {
                                    Ok(Ok(res)) => PromptSelect::Completed {
                                        res,
                                        forced_disconnect: false,
                                    },
                                    Ok(Err(err)) => PromptSelect::Completed {
                                        res: Err(AcpdError::Protocol(format!(
                                            "prompt task aborted: {err}"
                                        ))),
                                        forced_disconnect: false,
                                    },
                                    Err(_) => {
                                        // Upstream failed to honor cooperative `session/cancel`
                                        // within `cancel_grace`; tear down the wedged transport
                                        // ONLY if this turn generation is still active so we can
                                        // never clobber a newer turn's connection.
                                        let detached = self
                                            .detach_live_handle_if_gen(&session_id, my_gen)
                                            .await;
                                        prompt_task.abort();
                                        detached.finish().await;
                                        PromptSelect::Completed {
                                            res: Ok(SessionPromptResult {
                                                stop_reason: StopReason::Cancelled,
                                                usage: None,
                                                meta: None,
                                            }),
                                            forced_disconnect: true,
                                        }
                                    }
                                }
                            }
                            Err(_) => {
                                // Cancel sender dropped without an explicit signal. Abort
                                // immediately if our turn generation was already superseded;
                                // otherwise keep waiting while STILL honoring `turn_timeout_fut`
                                // and `yield_fut` so timeouts can never be bypassed.
                                let superseded = {
                                    let map = self.inner.sessions.lock().await;
                                    map.get(&session_id)
                                        .map_or(true, |s| s.active_turn_gen != my_gen)
                                };
                                if superseded {
                                    prompt_task.abort();
                                    PromptSelect::AlreadySettledExternally
                                } else {
                                    tokio::select! {
                                        join_res = &mut prompt_task => {
                                            let res = match join_res {
                                                Ok(r) => r,
                                                Err(err) => Err(AcpdError::Protocol(format!(
                                                    "prompt task aborted: {err}"
                                                ))),
                                            };
                                            PromptSelect::Completed { res, forced_disconnect: false }
                                        }
                                        _ = &mut yield_fut => PromptSelect::YieldedToBackground(prompt_task),
                                        _ = &mut turn_timeout_fut => {
                                            let detached = self
                                                .detach_live_handle_if_gen(&session_id, my_gen)
                                                .await;
                                            prompt_task.abort();
                                            detached.finish().await;
                                            PromptSelect::Completed {
                                                res: Err(AcpdError::Timeout(
                                                    "prompt turn exceeded configured timeout budget"
                                                        .to_string(),
                                                )),
                                                forced_disconnect: true,
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                };

                let (prompt_res, detached_task, forced_disconnect) = match select_outcome {
                    PromptSelect::AlreadySettledExternally => {
                        turn_guard.disarm();
                        return;
                    }
                    PromptSelect::Completed {
                        res,
                        forced_disconnect,
                    } => {
                        let still_mine = {
                            let mut map = self.inner.sessions.lock().await;
                            match map.get_mut(&session_id) {
                                Some(sess) if sess.active_turn_gen == my_gen => {
                                    sess.foreground_yield_tx = None;
                                    sess.active_turn_cancel = None;
                                    true
                                }
                                _ => false,
                            }
                        };
                        if !still_mine {
                            turn_guard.disarm();
                            return;
                        }
                        (res, None, forced_disconnect)
                    }
                    PromptSelect::YieldedToBackground(handle) => {
                        let (bg_cancel_tx, bg_cancel_rx) = oneshot::channel();
                        let (still_mine, step_usage) = {
                            let mut map = self.inner.sessions.lock().await;
                            match map.get_mut(&session_id) {
                                Some(s) if s.active_turn_gen == my_gen => {
                                    s.foreground_yield_tx = None;
                                    s.active_turn_cancel = Some(bg_cancel_tx);
                                    s.detached_bg_wait_gen = Some(my_gen);
                                    (true, s.last_step_turn_usage.take())
                                }
                                _ => (false, None),
                            }
                        };
                        if !still_mine {
                            handle.abort();
                            turn_guard.disarm();
                            return;
                        }
                        (
                            Ok(SessionPromptResult {
                                stop_reason: StopReason::EndTurn,
                                usage: step_usage,
                                meta: None,
                            }),
                            Some((handle, bg_cancel_rx)),
                            false,
                        )
                    }
                };

                // 4. Finalize turn via the shared settlement state machine (preserving detached
                //    background tasks unless forced_disconnect), update provider affinity, drain
                //    `steer_buffer` first, run boundary/post-turn compaction + auto-continue, then
                //    FIFO `queued_prompts`.
                let yielded_to_background = detached_task.is_some();
                match prompt_res {
                    Ok(res) => {
                        let duration_ms = turn_start.elapsed().as_millis() as u64;
                        next_item = self
                            .settle_turn_result(
                                &session_id,
                                res,
                                Some(duration_ms),
                                my_gen,
                                false,
                                yielded_to_background,
                                forced_disconnect,
                                &restore_after_turn,
                                Some((&client, &acp_sid)),
                            )
                            .await;
                        turn_guard.disarm();
                        // Spawn detached waiter AFTER foreground yield settlement completes so the
                        // two settlements never race each other if the background task resolves
                        // immediately. Proactive background-timer wakeups execute the exact same
                        // settlement state machine guarded by `my_gen`, honor `prompt.cancel`
                        // within `cancel_grace` even if the upstream agent hangs after a failed
                        // tool call, and never strand the session in `Running` on RPC errors.
                        if let Some((mut handle, mut bg_cancel_rx)) = detached_task {
                            let engine_bg = self.clone();
                            let sid_bg = session_id.clone();
                            let bg_cancel_grace = self.inner.config.runtime.timeouts.cancel_grace;
                            tokio::spawn(async move {
                                enum DetachedWaitOutcome {
                                    Completed(SessionPromptResult),
                                    Failed(String),
                                    ForceCancelled { force_steer: bool },
                                    AlreadySettled,
                                }

                                let outcome = tokio::select! {
                                    join_res = &mut handle => match join_res {
                                        Ok(Ok(res)) => DetachedWaitOutcome::Completed(res),
                                        Ok(Err(err)) => DetachedWaitOutcome::Failed(err.to_string()),
                                        Err(err) => DetachedWaitOutcome::Failed(format!(
                                            "background prompt task aborted: {err}"
                                        )),
                                    },
                                    interrupt = &mut bg_cancel_rx => match interrupt {
                                        Ok(TurnInterrupt::PeerClosed | TurnInterrupt::Disconnected) => {
                                            handle.abort();
                                            DetachedWaitOutcome::AlreadySettled
                                        }
                                        Ok(sig @ (TurnInterrupt::UserCancelled | TurnInterrupt::ForceSteer)) => {
                                            let force_steer = matches!(sig, TurnInterrupt::ForceSteer);
                                            match tokio::time::timeout(bg_cancel_grace, &mut handle).await {
                                                Ok(Ok(Ok(res))) => DetachedWaitOutcome::Completed(res),
                                                _ => {
                                                    handle.abort();
                                                    DetachedWaitOutcome::ForceCancelled { force_steer }
                                                }
                                            }
                                        }
                                        Err(_) => {
                                            // Cancel sender was replaced or dropped; if superseded by a
                                            // newer foreground turn, let the old RPC drain quietly without
                                            // touching session state; otherwise keep waiting on `handle`.
                                            let superseded = {
                                                let map = engine_bg.inner.sessions.lock().await;
                                                map.get(&sid_bg)
                                                    .map_or(true, |s| s.active_turn_gen != my_gen)
                                            };
                                            if superseded {
                                                return;
                                            }
                                            match handle.await {
                                                Ok(Ok(res)) => DetachedWaitOutcome::Completed(res),
                                                Ok(Err(err)) => DetachedWaitOutcome::Failed(err.to_string()),
                                                Err(err) => DetachedWaitOutcome::Failed(format!(
                                                    "background prompt task aborted: {err}"
                                                )),
                                            }
                                        }
                                    }
                                };

                                match outcome {
                                    DetachedWaitOutcome::AlreadySettled => {
                                        let mut map = engine_bg.inner.sessions.lock().await;
                                        if let Some(sess) = map.get_mut(&sid_bg) {
                                            if sess.active_turn_gen == my_gen {
                                                sess.detached_bg_wait_gen = None;
                                            }
                                        }
                                    }
                                    DetachedWaitOutcome::Failed(err_msg) => {
                                        let (should_mark_error, drained_approvals, child_completed) = {
                                            let mut map = engine_bg.inner.sessions.lock().await;
                                            if let Some(sess) = map.get_mut(&sid_bg) {
                                                if sess.active_turn_gen == my_gen
                                                    && !sess.compacting
                                                {
                                                    sess.detached_bg_wait_gen = None;
                                                    sess.active_turn_cancel = None;
                                                    sess.pending_compaction = None;
                                                    sess.state.header.has_pending_permission =
                                                        false;
                                                    sess.state.header.has_pending_question = false;
                                                    let drained = engine_bg
                                                        .drain_pending_approvals_under_sessions_lock(
                                                            &sid_bg,
                                                        )
                                                        .await;
                                                    let active = matches!(
                                                        sess.state.header.status,
                                                        SessionStatus::Running
                                                            | SessionStatus::Connecting
                                                            | SessionStatus::NeedsPermission
                                                    );
                                                    // If the child had already soft-yielded foreground
                                                    // to `Idle`, `mark_session_error_if_gen` is skipped;
                                                    // atomically take `active_turn_parent_target` here
                                                    // so `orchestration.child_completed(failed)` is
                                                    // never dropped.
                                                    let child_ev = if !active {
                                                        let now = now_rfc3339();
                                                        engine_bg.take_child_completed_event(
                                                            sess,
                                                            ChildCompletionStatus::Failed,
                                                            Some(&err_msg),
                                                            &now,
                                                        )
                                                    } else {
                                                        None
                                                    };
                                                    (active, drained, child_ev)
                                                } else {
                                                    (false, Vec::new(), None)
                                                }
                                            } else {
                                                (false, Vec::new(), None)
                                            }
                                        };
                                        if !drained_approvals.is_empty() {
                                            engine_bg
                                                .finish_cancelled_approvals(drained_approvals)
                                                .await;
                                        }
                                        if should_mark_error {
                                            engine_bg
                                                .mark_session_error_if_gen(
                                                    &sid_bg,
                                                    Some(my_gen),
                                                    err_msg,
                                                )
                                                .await;
                                        } else if let Some(ev) = child_completed {
                                            engine_bg.emit_and_deliver_child_completed(ev).await;
                                        }
                                    }
                                    DetachedWaitOutcome::ForceCancelled { force_steer } => {
                                        let (
                                            live_to_kill,
                                            next_after_wakeup,
                                            scheduled_compaction,
                                            drained_approvals,
                                        ) = {
                                            let mut map = engine_bg.inner.sessions.lock().await;
                                            let Some(sess) = map.get_mut(&sid_bg) else {
                                                return;
                                            };
                                            if sess.active_turn_gen != my_gen || sess.compacting {
                                                return;
                                            }
                                            let live = sess.detach_live();
                                            sess.state.acp_session_id = None;
                                            sess.state.header.has_pending_permission = false;
                                            sess.state.header.has_pending_question = false;
                                            sess.detached_bg_wait_gen = None;
                                            sess.active_turn_cancel = None;
                                            let pending_compact = sess.pending_compaction.take();
                                            sess.telemetry.reset();

                                            let now = now_rfc3339();
                                            let cancel_res = SessionPromptResult {
                                                stop_reason: StopReason::Cancelled,
                                                usage: None,
                                                meta: None,
                                            };
                                            let mut ops = sess.state.apply_turn_result(
                                                &cancel_res,
                                                &now,
                                                None,
                                            );
                                            if sess.state.usage.live_tps.take().is_some() {
                                                ops.push(TranscriptDeltaOp::UsageUpdate {
                                                    usage: sess.state.usage.clone(),
                                                });
                                            }
                                            let _ = sess.semantic.on_agent_disconnected();
                                            if sess.semantic.take_background_dirty() {
                                                ops.push(sess.background_tasks_replace_op());
                                            }
                                            let mut popped =
                                                if force_steer && !sess.steer_buffer.is_empty() {
                                                    let steered = sess.steer_buffer.pop_front();
                                                    sess.steer_phase = SteerPhase::Idle;
                                                    ops.push(sess.steer_state_update_op());
                                                    steered
                                                } else {
                                                    if sess.steer_phase != SteerPhase::Idle
                                                        || !sess.steer_buffer.is_empty()
                                                    {
                                                        sess.steer_buffer.clear();
                                                        sess.steer_phase = SteerPhase::Idle;
                                                        ops.push(sess.steer_state_update_op());
                                                    }
                                                    None
                                                };
                                            let scheduled_compaction = if force_steer {
                                                pending_compact.and_then(|pc| {
                                                    if pc.cancelling
                                                        && !sess.compacting
                                                        && (pc.trigger
                                                            != crate::acp::CompactionTrigger::Auto
                                                            || !sess.auto_compact_halted)
                                                        && (popped.is_none()
                                                            || pc.trigger
                                                                == crate::acp::CompactionTrigger::Manual)
                                                    {
                                                        if let Some(steered) = popped.take() {
                                                            sess.steer_buffer.push_front(steered);
                                                            ops.push(sess.steer_state_update_op());
                                                        }
                                                        try_reserve_compaction(sess).map(
                                                            |reservation| {
                                                                if pc.trigger
                                                                    == crate::acp::CompactionTrigger::Auto
                                                                {
                                                                    sess.last_auto_compacted_context_used =
                                                                        Some(sess.state.usage.context_used);
                                                                }
                                                                (pc, reservation)
                                                            },
                                                        )
                                                    } else {
                                                        None
                                                    }
                                                })
                                            } else {
                                                None
                                            };
                                            let defer_child_completion_for_auto_continue =
                                                scheduled_compaction
                                                    .as_ref()
                                                    .is_some_and(|(pc, _)| pc.auto_continue);
                                            let child_completed =
                                                if defer_child_completion_for_auto_continue {
                                                    None
                                                } else {
                                                    engine_bg.take_child_completed_event(
                                                        sess,
                                                        ChildCompletionStatus::Cancelled,
                                                        Some("Turn cancelled."),
                                                        &now,
                                                    )
                                                };
                                            let (popped_reserved, popped_fx) =
                                                if let Some(item_p) = popped.take() {
                                                    match engine_bg
                                                        .reserve_turn_on_session(sess, &item_p)
                                                    {
                                                        Some((next_gen, fx)) => {
                                                            (Some((item_p, next_gen)), Some(fx))
                                                        }
                                                        None => {
                                                            sess.steer_buffer.push_front(item_p);
                                                            ops.push(sess.steer_state_update_op());
                                                            if scheduled_compaction.is_none() {
                                                                sess.active_turn_gen = sess
                                                                    .active_turn_gen
                                                                    .wrapping_add(1);
                                                            }
                                                            (None, None)
                                                        }
                                                    }
                                                } else {
                                                    if scheduled_compaction.is_none() {
                                                        sess.active_turn_gen =
                                                            sess.active_turn_gen.wrapping_add(1);
                                                    }
                                                    (None, None)
                                                };
                                            engine_bg.emit_ops_immediately(&sid_bg, sess, ops);
                                            if let Some(ev) = child_completed {
                                                engine_bg.emit_and_deliver_child_completed_locked(
                                                    &mut map, ev,
                                                );
                                            }
                                            if let Some(fx) = popped_fx {
                                                engine_bg.apply_reserved_turn_effects_locked(
                                                    &mut map, &sid_bg, fx,
                                                );
                                            }
                                            let drained = engine_bg
                                                .drain_pending_approvals_under_sessions_lock(
                                                    &sid_bg,
                                                )
                                                .await;
                                            (
                                                engine_bg.track_detached_live(live),
                                                popped_reserved,
                                                scheduled_compaction,
                                                drained,
                                            )
                                        };
                                        let mut pre_compact_guard =
                                            scheduled_compaction.as_ref().map(|(_, (gen, _))| {
                                                CompactionGuard::new(
                                                    engine_bg.clone(),
                                                    sid_bg.clone(),
                                                    *gen,
                                                )
                                            });
                                        if !drained_approvals.is_empty() {
                                            engine_bg
                                                .finish_cancelled_approvals(drained_approvals)
                                                .await;
                                        }
                                        live_to_kill.finish().await;
                                        let mut next_after = next_after_wakeup;
                                        if let Some((pc, reservation)) = scheduled_compaction {
                                            let exit = engine_bg
                                                .execute_session_compaction(
                                                    &sid_bg,
                                                    pc.instructions,
                                                    pc.trigger,
                                                    pc.auto_continue,
                                                    Some(reservation),
                                                )
                                                .await;
                                            if let Some(mut guard) = pre_compact_guard.take() {
                                                guard.disarm();
                                            }
                                            match exit {
                                                CompactionExit::AutoContinue(item, gen) => {
                                                    next_after = Some((*item, gen));
                                                }
                                                CompactionExit::PopNext => {
                                                    if next_after.is_none() {
                                                        next_after = engine_bg
                                                            .pop_next_after_compaction(&sid_bg)
                                                            .await;
                                                    }
                                                }
                                                CompactionExit::Stop => {}
                                            }
                                        }
                                        if let Some((next_item, next_gen)) = next_after {
                                            engine_bg
                                                .run_prompt_turn(sid_bg, next_item, next_gen)
                                                .await;
                                        }
                                    }
                                    DetachedWaitOutcome::Completed(res) => {
                                        let empty_restore = BTreeMap::new();
                                        if let Some((next_after_wakeup, next_gen)) = engine_bg
                                            .settle_turn_result(
                                                &sid_bg,
                                                res,
                                                None,
                                                my_gen,
                                                true,
                                                false,
                                                false,
                                                &empty_restore,
                                                None,
                                            )
                                            .await
                                        {
                                            engine_bg
                                                .run_prompt_turn(
                                                    sid_bg,
                                                    next_after_wakeup,
                                                    next_gen,
                                                )
                                                .await;
                                        }
                                    }
                                }
                            });
                        }
                    }
                    Err(err) => {
                        let (still_my_gen, drained_approvals) = {
                            let mut map = self.inner.sessions.lock().await;
                            match map.get_mut(&session_id) {
                                Some(sess) if sess.active_turn_gen == my_gen => {
                                    sess.state.header.has_pending_permission = false;
                                    sess.state.header.has_pending_question = false;
                                    let drained = self
                                        .drain_pending_approvals_under_sessions_lock(&session_id)
                                        .await;
                                    (true, drained)
                                }
                                _ => (false, Vec::new()),
                            }
                        };
                        if !drained_approvals.is_empty() {
                            self.finish_cancelled_approvals(drained_approvals).await;
                        }
                        if still_my_gen && !forced_disconnect && !restore_after_turn.is_empty() {
                            self.apply_config_map_for_turn(
                                &session_id,
                                &client,
                                &acp_sid,
                                &restore_after_turn,
                            )
                            .await;
                        }
                        turn_guard.disarm();
                        if still_my_gen {
                            self.mark_session_error_if_gen(
                                &session_id,
                                Some(my_gen),
                                err.to_string(),
                            )
                            .await;
                        }
                        return;
                    }
                }
            }
        })
    }

    /// Handles inbound `session.compact` requests from hosts/clients (`ADR 0004 v2`).
    ///
    /// - When idle, reserves the session-exclusive compaction lock and starts immediately.
    /// - When actively running, reuses the ADR 0002 `ToolBoundaryReached` boundary: if no
    ///   foreground tools are executing, cancels immediately and compacts; otherwise waits
    ///   for active foreground tools to finish before cancelling and compacting cleanly.
    pub(super) async fn handle_session_compact(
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
                drained_approvals: Vec<super::PendingApprovalEntry>,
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
