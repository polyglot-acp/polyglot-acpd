//! Prompt dispatch, FIFO queuing, mid-turn steering, cancellation, cross-session delegation, and turn execution.

use std::collections::BTreeMap;
use std::time::Instant;

use serde_json::json;
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::acp::{ContentBlock, SessionPromptResult, StopReason};
use crate::client::SteerOutcome;
use crate::config::HostPolicy;
use crate::error::AcpdError;
use crate::hub::{
    AgentActivityState, ChildCompletedEvent, ChildCompletionStatus, ComposerAttachmentKind,
    Envelope, PromptAttachmentInput, PromptCancelRequest, PromptDispatchMode,
    PromptQueueControlRequest, PromptSendRequest, ProviderAffinityRecord, SendToSessionRequest,
    SessionStatus, SteerPhase, TranscriptDeltaOp, TranscriptEntry,
};
use crate::now_rfc3339;
use crate::reducer::SessionState;

use super::connection::ConnectOwner;
use super::hook::BeforePromptHookOutcome;
use super::{
    new_msg_id, AcpdEngine, CompactionInterrupt, LiveAgentHandle, ManagedSession,
    PendingBoundaryCompaction, QueuedPrompt, TurnInterrupt,
};

/// Settlement disposition returned by [`AcpdEngine::execute_session_compaction`], explicitly
/// distinguishing local settlement eligible to drain queued/steered prompts from external
/// cancellation, disconnect, or unexpected EOF where callers must stop without respawning.
pub(super) enum CompactionExit {
    /// Mid-turn auto-compaction atomically reserved a silent continuation turn.
    AutoContinue(Box<QueuedPrompt>, u64),
    /// Compaction settled locally; caller may pop buffered steer or unpaused queued prompts.
    PopNext,
    /// Compaction was superseded externally (`Disconnected`, `PeerClosed`, generation mismatch,
    /// missing session), hit unexpected EOF, or was explicitly cancelled by the user; caller
    /// must not drain queued prompts or respawn.
    Stop,
}

impl AcpdEngine {
    // Legacy complexity (101/25); split during P2 prompt refactor.
    #[allow(clippy::cognitive_complexity)]
    pub(super) async fn handle_prompt_send(&self, corr_id: String, req: PromptSendRequest) {
        let cmid = req.client_message_id.clone();
        let mut disconnect_live: Option<LiveAgentHandle> = None;

        let (is_running, staged_config_snapshot) = {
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
            (running, merged_overrides)
        };

        if let Some(mut live) = disconnect_live {
            live.client.close().await;
            if let Some(mut child) = live.child.take() {
                child.kill_tree().await;
            }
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
    // Legacy complexity (35/25); split during P2 prompt refactor.
    #[allow(clippy::cognitive_complexity)]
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
            (live, steered_next, drained_approvals)
        };
        if !settled.2.is_empty() {
            self.finish_cancelled_approvals(settled.2).await;
        }
        self.cancel_pending_hooks_for_session(session_id).await;
        if let Some(live) = settled.0 {
            close_live_handle(live).await;
        }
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
                        let live_to_kill = self.detach_live_handle_if_gen(&session_id, my_gen).await;
                        prompt_task.abort();
                        if let Some(live) = live_to_kill {
                            close_live_handle(live).await;
                        }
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
                                        let live_to_kill = self
                                            .detach_live_handle_if_gen(&session_id, my_gen)
                                            .await;
                                        prompt_task.abort();
                                        if let Some(live) = live_to_kill {
                                            close_live_handle(live).await;
                                        }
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
                                            let live_to_kill = self
                                                .detach_live_handle_if_gen(&session_id, my_gen)
                                                .await;
                                            prompt_task.abort();
                                            if let Some(live) = live_to_kill {
                                                close_live_handle(live).await;
                                            }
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
                                            (live, popped_reserved, scheduled_compaction, drained)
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
                                        if let Some(live) = live_to_kill {
                                            close_live_handle(live).await;
                                        }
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

    /// Single-source-of-truth turn settlement state machine shared by foreground turns
    /// (`run_prompt_turn`) and detached background-waiter completions (`ADR 0002`, `ADR 0004 v2`).
    ///
    /// Guarantees both paths atomically drain orphaned approvals under canonical `sessions` ->
    /// `approvals` lock order, settle transcript & telemetry state, advance
    /// `live_synced_up_to_entry_id` and `provider_affinities`, drain `steer_buffer`, execute
    /// scheduled mid-turn/post-turn compaction (via generation-checked `try_reserve_compaction`)
    /// and silent `auto_continue_after_compaction`, apply `deferred_config_updates`, and reserve
    /// the next FIFO turn via `try_reserve_turn_status`. Never holds `self.inner.sessions` across
    /// an external RPC `.await`.
    ///
    /// # Callers (upstream)
    /// - `AcpdEngine::run_prompt_turn` (foreground completion and soft background yield)
    /// - Spawned detached background-waiter task in `AcpdEngine::run_prompt_turn`
    ///
    /// # Callees (downstream)
    /// - `AcpdEngine::drain_pending_approvals_under_sessions_lock`,
    ///   `AcpdEngine::finish_cancelled_approvals`, `AcpdEngine::apply_config_map_for_turn`,
    ///   `SessionState::apply_turn_result_with_background`, `TurnTelemetryTracker::on_turn_settle`,
    ///   `SemanticEventAggregator::on_turn_settled`, `AcpdEngine::execute_session_compaction`,
    ///   `AcpdEngine::pop_next_after_compaction`.
    // Legacy complexity (58/25); split during P2 prompt refactor.
    #[allow(clippy::too_many_arguments, clippy::cognitive_complexity)]
    async fn settle_turn_result(
        &self,
        session_id: &str,
        res: SessionPromptResult,
        duration_ms: Option<u64>,
        my_gen: u64,
        is_detached_completion: bool,
        yielded_to_background: bool,
        forced_disconnect: bool,
        restore_after_turn: &BTreeMap<String, String>,
        turn_client: Option<(&crate::client::AcpClient, &str)>,
    ) -> Option<(QueuedPrompt, u64)> {
        // 1. Guard stale completion and atomically drain orphaned pending approvals under the
        //    canonical `sessions` -> `approvals` lock order so a late-waking turn can never cancel
        //    a newer turn's approval prompt.
        let drained_approvals = {
            let mut map = self.inner.sessions.lock().await;
            let sess = map.get_mut(session_id)?;
            if sess.active_turn_gen != my_gen {
                // Superseded by a newer foreground prompt turn — ignore stale completion.
                return None;
            }
            if is_detached_completion && sess.compacting {
                return None;
            }
            if yielded_to_background
                && (sess.detached_bg_wait_gen != Some(my_gen) || sess.active_turn_cancel.is_none())
            {
                // `prompt.cancel`, `session.compact`, or Tier-2 `Steer` already claimed the
                // yielded detached background waiter; let the detached waiter own settling
                // `my_gen` and tearing down any unresponsive peer.
                return None;
            }
            if is_detached_completion {
                sess.detached_bg_wait_gen = None;
                sess.active_turn_cancel = None;
            }
            sess.state.header.has_pending_permission = false;
            sess.state.header.has_pending_question = false;
            self.drain_pending_approvals_under_sessions_lock(session_id)
                .await
        };
        if !drained_approvals.is_empty() {
            self.finish_cancelled_approvals(drained_approvals).await;
        }

        // 2. Restore any single-turn mode overrides (e.g. queued `/plan <args>`) safely after turn.
        if !forced_disconnect
            && !restore_after_turn.is_empty()
            && res.stop_reason != StopReason::Cancelled
        {
            if let Some((client, acp_sid)) = turn_client {
                self.apply_config_map_for_turn(session_id, client, acp_sid, restore_after_turn)
                    .await;
            }
        }

        // 3. Apply turn settlement state transitions atomically under the session lock.
        let settle_now = Instant::now();
        let (queued_next, deferred_flush, deferred_client, scheduled_compaction, late_approvals) = {
            let mut map = self.inner.sessions.lock().await;
            let sess = map.get_mut(session_id)?;
            if sess.active_turn_gen != my_gen {
                // Superseded while awaiting config restoration.
                return None;
            }
            if is_detached_completion && sess.compacting {
                return None;
            }
            if yielded_to_background
                && (sess.detached_bg_wait_gen != Some(my_gen) || sess.active_turn_cancel.is_none())
            {
                // Claimed by `prompt.cancel` / `session.compact` / `Steer` while awaiting
                // `restore_after_turn`; let the detached waiter settle `my_gen`.
                return None;
            }
            if is_detached_completion {
                sess.detached_bg_wait_gen = None;
                sess.active_turn_cancel = None;
            }
            let full_disconnect_settle = forced_disconnect
                || (is_detached_completion && res.stop_reason == StopReason::Cancelled);
            let now = now_rfc3339();
            let mut ops = if full_disconnect_settle {
                // Live peer was detached & killed (suppressing `PeerEvent::Closed`) or a detached
                // background wakeup was cancelled; finalize ALL open entries (including killed
                // background daemons) instead of excluding `bg_ids`.
                sess.state.apply_turn_result(&res, &now, duration_ms)
            } else {
                let bg_ids = sess.semantic.background_tool_call_ids().clone();
                sess.state
                    .apply_turn_result_with_background(&res, &now, duration_ms, &bg_ids)
            };
            let settled_tel = sess.telemetry.on_turn_settle(
                settle_now,
                res.usage.as_ref(),
                &self.inner.config.runtime.telemetry,
            );
            let resolved_limit = sess
                .compaction_policy
                .resolve_effective_limit(sess.state.usage.context_size)
                .or(sess.upstream_effective_compact_limit);
            let limit_changed = sess.state.usage.effective_compact_limit != resolved_limit;
            sess.state.usage.effective_compact_limit = resolved_limit;
            if sess.state.apply_turn_telemetry(settled_tel) || limit_changed {
                ops.push(TranscriptDeltaOp::UsageUpdate {
                    usage: sess.state.usage.clone(),
                });
            }
            if full_disconnect_settle {
                let _ = sess.semantic.on_agent_disconnected();
            } else {
                let _ = sess.semantic.on_turn_settled(res.stop_reason);
            }
            if sess.semantic.take_background_dirty() {
                ops.push(sess.background_tasks_replace_op());
            }
            if let Some(aid) = sess.state.acp_session_id.clone() {
                let agent_id = sess.state.header.agent_id.clone();
                // Exclude still-queued child-completion entries whose wakeup turns have not
                // yet run on this provider, so the sync watermark never advances past unseen
                // mid-turn `ChildCompletion` entries.
                let pending_queued_cc_ids: std::collections::HashSet<&str> = sess
                    .queued_prompts
                    .iter()
                    .filter_map(|q| q.child_completion_entry_id.as_deref())
                    .collect();
                let entry_count = sess
                    .state
                    .entries
                    .iter()
                    .filter(|e| {
                        !crate::reducer::entry_is_detached(e)
                            && crate::reducer::entry_branch_id(e).is_none()
                            && !pending_queued_cc_ids.contains(crate::reducer::entry_id_of(e))
                    })
                    .count() as u64;
                let last_entry_id = sess
                    .state
                    .entries
                    .iter()
                    .rev()
                    .find(|e| {
                        !crate::reducer::entry_is_detached(e)
                            && crate::reducer::entry_branch_id(e).is_none()
                            && !pending_queued_cc_ids.contains(crate::reducer::entry_id_of(e))
                    })
                    .map(|e| crate::reducer::entry_id_of(e).to_string());
                sess.live_synced_up_to_entry_id = last_entry_id.clone();
                sess.provider_affinities.insert(
                    agent_id,
                    ProviderAffinityRecord {
                        acp_session_id: aid,
                        synced_entry_count: entry_count,
                        branch_id: None,
                        mainline_epoch: sess.state.mainline_epoch,
                        synced_up_to_entry_id: last_entry_id,
                        invalidated: false,
                    },
                );
                ops.push(sess.affinities_replace_op());
            }

            // Priority 1: Dedicated `steer_buffer` always bypasses FIFO queue & pause state
            // (including when the prior turn ended with `StopReason::Cancelled` from steer).
            let mut popped = if !sess.steer_buffer.is_empty()
                && (sess.steer_phase == SteerPhase::Cancelling
                    || sess.steer_phase == SteerPhase::AwaitingToolBoundary
                    || res.stop_reason != crate::acp::StopReason::Cancelled)
            {
                let steered = sess.steer_buffer.pop_front();
                sess.steer_phase = SteerPhase::Idle;
                ops.push(sess.steer_state_update_op());
                steered
            } else {
                if sess.steer_phase != SteerPhase::Idle {
                    sess.steer_phase = SteerPhase::Idle;
                    ops.push(sess.steer_state_update_op());
                }
                None
            };

            // Tool-boundary scheduled compaction (manual mid-turn or Track 2 auto)
            // + Track 2 post-turn `EndTurn` safety net (`ADR 0004 v2`).
            let pending_compact = sess.pending_compaction.take();
            let scheduled_compaction = if let Some(mut pc) = pending_compact {
                let valid_settlement = (res.stop_reason == crate::acp::StopReason::Cancelled
                    && pc.cancelling)
                    || res.stop_reason == crate::acp::StopReason::EndTurn;
                // Only auto-continue when our boundary cancel actually interrupted
                // an unfinished turn; if the turn already finished with `EndTurn`,
                // compact cleanly without nudging an already-complete reply.
                if res.stop_reason == crate::acp::StopReason::EndTurn {
                    pc.auto_continue = false;
                }
                if valid_settlement
                    && !sess.compacting
                    && (pc.trigger != crate::acp::CompactionTrigger::Auto
                        || !sess.auto_compact_halted)
                    && (popped.is_none() || pc.trigger == crate::acp::CompactionTrigger::Manual)
                {
                    if let Some(steered) = popped.take() {
                        sess.steer_buffer.push_front(steered);
                        ops.push(sess.steer_state_update_op());
                    }
                    if let Some(reservation) = try_reserve_compaction(sess) {
                        if pc.trigger == crate::acp::CompactionTrigger::Auto {
                            sess.last_auto_compacted_context_used =
                                Some(sess.state.usage.context_used);
                        }
                        Some((pc, reservation))
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                let post_turn_auto = popped.is_none()
                    && !yielded_to_background
                    && res.stop_reason == crate::acp::StopReason::EndTurn
                    && !sess.compacting
                    && !sess.auto_compact_halted
                    && sess.compaction_policy.post_turn_auto_compact
                    && sess
                        .compaction_policy
                        .resolve_effective_limit(sess.state.usage.context_size)
                        .is_some_and(|limit| {
                            sess.state.usage.context_used >= limit
                                && sess.last_auto_compacted_context_used
                                    != Some(sess.state.usage.context_used)
                        });
                if post_turn_auto {
                    if let Some(reservation) = try_reserve_compaction(sess) {
                        sess.last_auto_compacted_context_used = Some(sess.state.usage.context_used);
                        Some((
                            PendingBoundaryCompaction {
                                instructions: None,
                                trigger: crate::acp::CompactionTrigger::Auto,
                                auto_continue: false,
                                cancelling: false,
                            },
                            reservation,
                        ))
                    } else {
                        None
                    }
                } else {
                    None
                }
            };
            let defer_child_completion_for_auto_continue = scheduled_compaction
                .as_ref()
                .is_some_and(|(pc, _)| pc.auto_continue);
            let child_completed = if defer_child_completion_for_auto_continue {
                // Mid-turn auto-compaction cancelled this ACP turn internally to compact and
                // auto-continue; preserve `active_turn_parent_target` intact across compaction
                // and into the resumed continuation turn rather than emitting premature `cancelled`.
                None
            } else if !yielded_to_background {
                let (status, override_summary) = if res.stop_reason == StopReason::Cancelled {
                    (ChildCompletionStatus::Cancelled, Some("Turn cancelled."))
                } else {
                    (ChildCompletionStatus::Completed, None)
                };
                self.take_child_completed_event(sess, status, override_summary, &now)
            } else if scheduled_compaction.is_some() {
                self.take_child_completed_event(
                    sess,
                    ChildCompletionStatus::Cancelled,
                    Some("Session compaction superseded detached background work."),
                    &now,
                )
            } else {
                None
            };

            // Priority 2: Strict FIFO `queued_prompts` on normal unpaused turn end.
            // On explicit cancellation, preserve queued prompts and guarantee paused state
            // even if an item was enqueued during the cancel grace window.
            // Defer popping when compaction is about to run so the queued prompt
            // remains visible & editable until compaction settles.
            if res.stop_reason == crate::acp::StopReason::Cancelled
                && popped.is_none()
                && scheduled_compaction.is_none()
                && !sess.queued_prompts.is_empty()
                && !sess.is_queue_paused
            {
                sess.is_queue_paused = true;
                sess.queue_pause_reason = Some("cancelled".to_string());
                ops.push(sess.queue_replace_op());
            }
            let mut popped_from_queue = false;
            if popped.is_none()
                && scheduled_compaction.is_none()
                && res.stop_reason != crate::acp::StopReason::Cancelled
                && !sess.is_queue_paused
            {
                let next_q = sess.queued_prompts.pop_front();
                if next_q.is_some() {
                    popped_from_queue = true;
                    sess.state.header.queued_prompt_count = sess.queued_prompts.len() as u32;
                    ops.push(sess.queue_replace_op());
                }
                popped = next_q;
            }

            let deferred_to_apply = if !forced_disconnect
                && popped.is_none()
                && !sess.deferred_config_updates.is_empty()
            {
                std::mem::take(&mut sess.deferred_config_updates)
            } else {
                BTreeMap::new()
            };
            let deferred_target = if deferred_to_apply.is_empty() {
                None
            } else {
                turn_client
                    .map(|(c, sid)| (c.clone(), sid.to_string()))
                    .or_else(|| {
                        sess.live.as_ref().and_then(|live| {
                            sess.state
                                .acp_session_id
                                .clone()
                                .map(|sid| (live.client.clone(), sid))
                        })
                    })
            };

            let (popped_reserved, popped_fx) = if let Some(item_p) = popped.take() {
                match self.reserve_turn_on_session(sess, &item_p) {
                    Some((next_gen, fx)) => (Some((item_p, next_gen)), Some(fx)),
                    None => {
                        if popped_from_queue {
                            sess.queued_prompts.push_front(item_p);
                            sess.state.header.queued_prompt_count =
                                sess.queued_prompts.len() as u32;
                            ops.push(sess.queue_replace_op());
                        } else {
                            sess.steer_buffer.push_front(item_p);
                            ops.push(sess.steer_state_update_op());
                        }
                        if scheduled_compaction.is_none()
                            && !yielded_to_background
                            && sess.detached_bg_wait_gen != Some(my_gen)
                        {
                            sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
                        }
                        (None, None)
                    }
                }
            } else {
                if scheduled_compaction.is_none()
                    && !yielded_to_background
                    && sess.detached_bg_wait_gen != Some(my_gen)
                {
                    // Only advance `active_turn_gen` once `my_gen` has fully settled;
                    // if this turn yielded to a detached background waiter, that waiter
                    // still owns `my_gen` until wakeup completes or is cancelled.
                    sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
                }
                (None, None)
            };

            self.emit_ops_immediately(session_id, sess, ops);
            if let Some(ev) = child_completed {
                self.emit_and_deliver_child_completed_locked(&mut map, ev);
            }
            if let Some(fx) = popped_fx {
                self.apply_reserved_turn_effects_locked(&mut map, session_id, fx);
            }
            let late_drained = self
                .drain_pending_approvals_under_sessions_lock(session_id)
                .await;
            (
                popped_reserved,
                deferred_to_apply,
                deferred_target,
                scheduled_compaction,
                late_drained,
            )
        };
        let mut pre_compact_guard = scheduled_compaction
            .as_ref()
            .map(|(_, (gen, _))| CompactionGuard::new(self.clone(), session_id.to_string(), *gen));
        if !late_approvals.is_empty() {
            self.finish_cancelled_approvals(late_approvals).await;
        }

        // 4. Apply deferred config updates and execute scheduled compaction + auto-continue
        //    strictly outside the `sessions` lock.
        if !forced_disconnect && !deferred_flush.is_empty() {
            if let Some((client, acp_sid)) = deferred_client {
                self.apply_config_map_for_turn(session_id, &client, &acp_sid, &deferred_flush)
                    .await;
            }
        }
        let mut next_after = queued_next;
        if let Some((pc, reservation)) = scheduled_compaction {
            let exit = self
                .execute_session_compaction(
                    session_id,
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
                        next_after = self.pop_next_after_compaction(session_id).await;
                    }
                }
                CompactionExit::Stop => {}
            }
        }
        next_after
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

    /// Pops the highest-priority prompt queued or force-steered while a compaction pass ran,
    /// atomically reserving its turn generation.
    async fn pop_next_after_compaction(&self, session_id: &str) -> Option<(QueuedPrompt, u64)> {
        let mut map = self.inner.sessions.lock().await;
        let sess = map.get_mut(session_id)?;
        if sess.compacting
            || matches!(
                sess.state.header.status,
                SessionStatus::Running | SessionStatus::Connecting | SessionStatus::NeedsPermission
            )
        {
            return None;
        }
        let mut ops = Vec::new();
        let mut popped_from_queue = false;
        let popped = if !sess.steer_buffer.is_empty() {
            let steered = sess.steer_buffer.pop_front();
            sess.steer_phase = SteerPhase::Idle;
            ops.push(sess.steer_state_update_op());
            steered
        } else {
            if sess.steer_phase != SteerPhase::Idle {
                sess.steer_phase = SteerPhase::Idle;
                ops.push(sess.steer_state_update_op());
            }
            if !sess.is_queue_paused {
                let next_q = sess.queued_prompts.pop_front();
                if next_q.is_some() {
                    popped_from_queue = true;
                    sess.state.header.queued_prompt_count = sess.queued_prompts.len() as u32;
                    ops.push(sess.queue_replace_op());
                }
                next_q
            } else {
                None
            }
        };
        let (reserved, reserved_fx) = match popped {
            Some(item) => match self.reserve_turn_on_session(sess, &item) {
                Some((gen, fx)) => (Some((item, gen)), Some(fx)),
                None => {
                    if popped_from_queue {
                        sess.queued_prompts.push_front(item);
                        sess.state.header.queued_prompt_count = sess.queued_prompts.len() as u32;
                        ops.push(sess.queue_replace_op());
                    } else {
                        sess.steer_buffer.push_front(item);
                        ops.push(sess.steer_state_update_op());
                    }
                    (None, None)
                }
            },
            None => (None, None),
        };
        self.emit_ops_immediately(session_id, sess, ops);
        if let Some(fx) = reserved_fx {
            self.apply_reserved_turn_effects_locked(&mut map, session_id, fx);
        }
        reserved
    }

    /// Executes unified session compaction via native RPC (when advertised/configured) with
    /// automatic `-32601` fallback to the provider's `/compact` slash command (`ADR 0004`).
    ///
    /// Optionally bounded by `TimeoutBudget::compaction` (`None` by default) and always
    /// interruptible via `active_compaction_cancel` (`prompt.cancel`, `force_interrupt` steer,
    /// `PeerEvent::Closed`, `session.disconnect`), with an RAII `CompactionGuard` guaranteeing
    /// lock release on panic/abort.
    ///
    /// When `auto_continue == true` (Track 2 mid-turn auto-compaction), atomically reserves
    /// the silent continuation turn under the settlement lock while preserving the interrupted
    /// turn's `active_turn_parent_target`, or emits the terminal `orchestration.child_completed`
    /// (`cancelled` / `failed`) if continuation is aborted or cannot start.
    // Legacy complexity (63/25); split during P2 prompt refactor.
    #[allow(clippy::cognitive_complexity)]
    pub(super) async fn execute_session_compaction(
        &self,
        session_id: &str,
        instructions: Option<String>,
        trigger: crate::acp::CompactionTrigger,
        auto_continue: bool,
        reservation: Option<(u64, oneshot::Receiver<CompactionInterrupt>)>,
    ) -> CompactionExit {
        let (
            agent_id,
            tokens_before,
            compact_entry_id,
            my_compact_gen,
            mut cancel_rx,
            mut cancel_rx_closed,
        ) = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(session_id) else {
                return CompactionExit::Stop;
            };
            let (gen, cancel_rx, cancel_rx_closed) = match reservation {
                Some((expected_gen, mut rx)) => {
                    if !sess.compacting || sess.active_compaction_gen != Some(expected_gen) {
                        return CompactionExit::Stop;
                    }
                    let early_interrupt = match sess.compaction_interrupted {
                        sig @ Some(
                            CompactionInterrupt::UserCancelled | CompactionInterrupt::ForceSteer,
                        ) => sig,
                        _ => None,
                    };
                    if let Some(sig) = early_interrupt {
                        sess.compacting = false;
                        sess.compaction_started = false;
                        sess.compaction_interrupted = None;
                        sess.active_compaction_gen = None;
                        sess.active_compaction_cancel = None;
                        let cancel_without_steer =
                            matches!(sig, CompactionInterrupt::UserCancelled)
                                || sess.steer_buffer.is_empty();
                        if cancel_without_steer {
                            let mut ops = Vec::new();
                            if sess.steer_phase != SteerPhase::Idle || !sess.steer_buffer.is_empty()
                            {
                                sess.steer_buffer.clear();
                                sess.steer_phase = SteerPhase::Idle;
                                ops.push(sess.steer_state_update_op());
                            }
                            if !sess.queued_prompts.is_empty() && !sess.is_queue_paused {
                                sess.is_queue_paused = true;
                                sess.queue_pause_reason = Some("cancelled".to_string());
                                ops.push(sess.queue_replace_op());
                            }
                            self.emit_ops_immediately(session_id, sess, ops);
                        }
                        if let Some(ev) = self.take_child_completed_event(
                            sess,
                            ChildCompletionStatus::Cancelled,
                            Some("Turn cancelled."),
                            &now_rfc3339(),
                        ) {
                            self.emit_and_deliver_child_completed_locked(&mut map, ev);
                        }
                        return if cancel_without_steer {
                            CompactionExit::Stop
                        } else {
                            CompactionExit::PopNext
                        };
                    }
                    let mut closed = false;
                    match rx.try_recv() {
                        Ok(CompactionInterrupt::PeerClosed | CompactionInterrupt::Disconnected) => {
                            return CompactionExit::Stop;
                        }
                        Ok(
                            sig @ (CompactionInterrupt::UserCancelled
                            | CompactionInterrupt::ForceSteer),
                        ) => {
                            sess.compacting = false;
                            sess.compaction_started = false;
                            sess.compaction_interrupted = None;
                            sess.active_compaction_gen = None;
                            sess.active_compaction_cancel = None;
                            let cancel_without_steer =
                                matches!(sig, CompactionInterrupt::UserCancelled)
                                    || sess.steer_buffer.is_empty();
                            if cancel_without_steer {
                                let mut ops = Vec::new();
                                if sess.steer_phase != SteerPhase::Idle
                                    || !sess.steer_buffer.is_empty()
                                {
                                    sess.steer_buffer.clear();
                                    sess.steer_phase = SteerPhase::Idle;
                                    ops.push(sess.steer_state_update_op());
                                }
                                if !sess.queued_prompts.is_empty() && !sess.is_queue_paused {
                                    sess.is_queue_paused = true;
                                    sess.queue_pause_reason = Some("cancelled".to_string());
                                    ops.push(sess.queue_replace_op());
                                }
                                self.emit_ops_immediately(session_id, sess, ops);
                            }
                            if let Some(ev) = self.take_child_completed_event(
                                sess,
                                ChildCompletionStatus::Cancelled,
                                Some("Turn cancelled."),
                                &now_rfc3339(),
                            ) {
                                self.emit_and_deliver_child_completed_locked(&mut map, ev);
                            }
                            return if cancel_without_steer {
                                CompactionExit::Stop
                            } else {
                                CompactionExit::PopNext
                            };
                        }
                        Err(oneshot::error::TryRecvError::Closed) => {
                            closed = true;
                        }
                        Err(oneshot::error::TryRecvError::Empty) => {}
                    }
                    (expected_gen, rx, closed)
                }
                None => {
                    let Some((gen, rx)) = try_reserve_compaction(sess) else {
                        return CompactionExit::Stop;
                    };
                    (gen, rx, false)
                }
            };
            sess.compaction_started = true;
            sess.compaction_summary_buf.clear();
            let before =
                (sess.state.usage.context_used > 0).then_some(sess.state.usage.context_used);
            sess.compaction_tokens_before = before;
            let cid = sess.state.next_entry_id("compact");
            let now = now_rfc3339();
            let mut ops = sess.state.apply_compaction_transition(
                Some(&cid),
                Some(crate::acp::CompactionStatus::InProgress),
                trigger,
                None,
                before,
                None,
                None,
                &now,
            );
            let next_status = if sess.live.is_some() {
                SessionStatus::Running
            } else {
                SessionStatus::Connecting
            };
            if sess.state.header.status != next_status
                || sess.state.header.activity_state != AgentActivityState::Working
            {
                sess.state.header.status = next_status;
                sess.state.header.activity_state = AgentActivityState::Working;
                ops.push(TranscriptDeltaOp::StatusUpdate {
                    status: next_status,
                    activity_state: AgentActivityState::Working,
                    detail: None,
                    last_stop_reason: None,
                });
            }
            self.push_ops_and_maybe_flush(sess, ops);
            if let Some(batch) = sess.coalescer.flush(session_id, sess.state.next_seq()) {
                sess.delta_ring.push(batch.clone());
                self.emit_delta(batch);
            }
            (
                sess.state.header.agent_id.clone(),
                before,
                cid,
                gen,
                cancel_rx,
                cancel_rx_closed,
            )
        };

        let mut compact_guard =
            CompactionGuard::new(self.clone(), session_id.to_string(), my_compact_gen);

        let manifest = self.find_manifest(&agent_id).await;
        let slash_cmd = manifest
            .as_ref()
            .map(|m| m.extensions.compaction.slash_command.clone())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "/compact".to_string());
        let manifest_rpc = manifest
            .as_ref()
            .and_then(|m| m.extensions.compaction.rpc_method.clone());

        let compaction_timeout_opt = self.inner.config.runtime.timeouts.compaction;
        let cancel_grace = self.inner.config.runtime.timeouts.cancel_grace;
        let compaction_timeout_fut = async move {
            match compaction_timeout_opt {
                Some(dur) => tokio::time::sleep(dur).await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::pin!(compaction_timeout_fut);

        // Phase 1: Ensure live ACP connection directly (never inside `work_task`), so
        // `UserCancelled` / `ForceSteer` / `PeerClosed` / timeout immediately drop `connect_fut`
        // without parking for `cancel_grace` or dispatching compaction onto a late-connecting peer.
        enum ConnectPhase {
            Connected(crate::client::AcpClient, String),
            Settled(CompactionOutcome, bool, Option<CompactionInterrupt>),
        }
        let connect_phase = {
            let connect_fut =
                self.ensure_connected(session_id, ConnectOwner::Compaction(my_compact_gen), None);
            tokio::pin!(connect_fut);
            let connect_res = tokio::select! {
                res = &mut connect_fut => Some(res),
                _ = &mut compaction_timeout_fut => {
                    None
                }
                interrupt = &mut cancel_rx, if !cancel_rx_closed => {
                    match interrupt {
                        Ok(CompactionInterrupt::PeerClosed | CompactionInterrupt::Disconnected) => {
                            compact_guard.disarm();
                            return CompactionExit::Stop;
                        }
                        Ok(sig @ (CompactionInterrupt::UserCancelled | CompactionInterrupt::ForceSteer)) => {
                            return self
                                .finish_compaction_settlement(
                                    session_id,
                                    my_compact_gen,
                                    &compact_entry_id,
                                    trigger,
                                    auto_continue,
                                    Some(sig),
                                    tokens_before,
                                    CompactionOutcome::Cancelled,
                                    true,
                                    None,
                                    &mut compact_guard,
                                )
                                .await;
                        }
                        Err(_) => {
                            cancel_rx_closed = true;
                            let superseded = {
                                let map = self.inner.sessions.lock().await;
                                map.get(session_id)
                                    .map_or(true, |s| s.active_compaction_gen != Some(my_compact_gen))
                            };
                            if superseded {
                                compact_guard.disarm();
                                return CompactionExit::Stop;
                            }
                            tokio::select! {
                                res = &mut connect_fut => Some(res),
                                _ = &mut compaction_timeout_fut => None,
                            }
                        }
                    }
                }
            };
            match connect_res {
                Some(Ok((client, acp_sid))) => ConnectPhase::Connected(client, acp_sid),
                Some(Err(err)) => {
                    let superseded = {
                        let map = self.inner.sessions.lock().await;
                        map.get(session_id)
                            .map_or(true, |s| s.active_compaction_gen != Some(my_compact_gen))
                    };
                    if superseded {
                        ConnectPhase::Settled(
                            CompactionOutcome::AlreadySettledExternally,
                            false,
                            None,
                        )
                    } else {
                        ConnectPhase::Settled(CompactionOutcome::Failed(err), false, None)
                    }
                }
                None => ConnectPhase::Settled(
                    CompactionOutcome::Failed(AcpdError::Timeout(format!(
                        "session compaction timed out after {}ms",
                        compaction_timeout_opt
                            .map(|d| d.as_millis())
                            .unwrap_or_default()
                    ))),
                    true,
                    None,
                ),
            }
        };

        let mut work_task: Option<tokio::task::JoinHandle<CompactionOutcome>> = None;
        let (outcome, need_abort_and_kill, mut interrupted_by) = match connect_phase {
            ConnectPhase::Settled(out, kill, intr) => (out, kill, intr),
            ConnectPhase::Connected(client, acp_sid) => {
                // Re-verify cancellation & compaction ownership BEFORE dispatching any upstream
                // compaction RPC or `/compact` prompt.
                let mut pre_dispatch_settled: Option<(
                    CompactionOutcome,
                    bool,
                    Option<CompactionInterrupt>,
                )> = None;
                if !cancel_rx_closed {
                    match cancel_rx.try_recv() {
                        Ok(CompactionInterrupt::PeerClosed | CompactionInterrupt::Disconnected) => {
                            pre_dispatch_settled =
                                Some((CompactionOutcome::AlreadySettledExternally, false, None));
                        }
                        Ok(
                            sig @ (CompactionInterrupt::UserCancelled
                            | CompactionInterrupt::ForceSteer),
                        ) => {
                            pre_dispatch_settled =
                                Some((CompactionOutcome::Cancelled, false, Some(sig)));
                        }
                        Err(oneshot::error::TryRecvError::Closed) => {
                            cancel_rx_closed = true;
                        }
                        Err(oneshot::error::TryRecvError::Empty) => {}
                    }
                }
                let advertised_rpc = if pre_dispatch_settled.is_none() {
                    let map = self.inner.sessions.lock().await;
                    match map.get(session_id) {
                        Some(s) if s.active_compaction_gen == Some(my_compact_gen) => {
                            if let Some(
                                sig @ (CompactionInterrupt::UserCancelled
                                | CompactionInterrupt::ForceSteer),
                            ) = s.compaction_interrupted
                            {
                                pre_dispatch_settled =
                                    Some((CompactionOutcome::Cancelled, false, Some(sig)));
                                None
                            } else {
                                s.live
                                    .as_ref()
                                    .and_then(|l| l.init_result.resolved_compact_method())
                            }
                        }
                        _ => {
                            pre_dispatch_settled =
                                Some((CompactionOutcome::AlreadySettledExternally, false, None));
                            None
                        }
                    }
                } else {
                    None
                };

                if let Some((out, kill, uc)) = pre_dispatch_settled {
                    (out, kill, uc)
                } else {
                    // Phase 2: Dispatch compaction RPC / `/compact` prompt on the live connection.
                    let rpc_method = advertised_rpc.or(manifest_rpc);
                    let mut spawned = tokio::spawn(async move {
                        let mut rpc_completed = false;
                        let mut summary_from_rpc: Option<String> = None;
                        let mut rpc_hard_err: Option<AcpdError> = None;

                        if let Some(method) = rpc_method {
                            match client
                                .compact_session(&method, &acp_sid, instructions.as_deref())
                                .await
                            {
                                Ok(val) => {
                                    rpc_completed = true;
                                    summary_from_rpc = val
                                        .get("summary")
                                        .or_else(|| val.get("retainedSummary"))
                                        .and_then(|v| {
                                            crate::providers::acp::wire::extract_compaction_summary_value(
                                                v, true,
                                            )
                                        });
                                }
                                Err(err) if err.is_method_not_found() => {
                                    rpc_completed = false;
                                }
                                Err(err) => {
                                    rpc_hard_err = Some(err);
                                }
                            }
                        }

                        if let Some(err) = rpc_hard_err {
                            CompactionOutcome::Failed(err)
                        } else if rpc_completed {
                            CompactionOutcome::Completed(summary_from_rpc)
                        } else {
                            let prompt_text = match instructions
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                            {
                                Some(instr) => format!("{slash_cmd} {instr}"),
                                None => slash_cmd,
                            };
                            let blocks = vec![ContentBlock::Text { text: prompt_text }];
                            match client.prompt(&acp_sid, blocks).await {
                                Ok(res) if res.stop_reason == StopReason::Cancelled => {
                                    CompactionOutcome::Cancelled
                                }
                                Ok(_) => CompactionOutcome::Completed(None),
                                Err(err) => CompactionOutcome::Failed(err),
                            }
                        }
                    });

                    let res_triple = tokio::select! {
                        join_res = &mut spawned => {
                            let out = match join_res {
                                Ok(o) => o,
                                Err(err) => CompactionOutcome::Failed(AcpdError::Protocol(format!(
                                    "compaction task aborted: {err}"
                                ))),
                            };
                            (out, false, None)
                        }
                        _ = &mut compaction_timeout_fut => {
                            (
                                CompactionOutcome::Failed(AcpdError::Timeout(format!(
                                    "session compaction timed out after {}ms",
                                    compaction_timeout_opt
                                        .map(|d| d.as_millis())
                                        .unwrap_or_default()
                                ))),
                                true,
                                None,
                            )
                        }
                        interrupt = &mut cancel_rx, if !cancel_rx_closed => {
                            cancel_rx_closed = true;
                            match interrupt {
                                Ok(CompactionInterrupt::PeerClosed | CompactionInterrupt::Disconnected) => {
                                    (CompactionOutcome::AlreadySettledExternally, false, None)
                                }
                                Ok(sig @ (CompactionInterrupt::UserCancelled | CompactionInterrupt::ForceSteer)) => {
                                    match tokio::time::timeout(cancel_grace, &mut spawned).await {
                                        Ok(Ok(CompactionOutcome::Completed(summary))) => {
                                            (CompactionOutcome::Completed(summary), false, Some(sig))
                                        }
                                        Ok(Ok(_)) => (CompactionOutcome::Cancelled, false, Some(sig)),
                                        Ok(Err(_)) | Err(_) => (CompactionOutcome::Cancelled, true, Some(sig)),
                                    }
                                }
                                Err(_) => {
                                    // Cancel sender dropped without an explicit signal. Exit immediately if
                                    // compaction ownership was already superseded; otherwise keep waiting
                                    // while STILL racing `compaction_timeout_fut`.
                                    let superseded = {
                                        let map = self.inner.sessions.lock().await;
                                        map.get(session_id)
                                            .map_or(true, |s| s.active_compaction_gen != Some(my_compact_gen))
                                    };
                                    if superseded {
                                        (CompactionOutcome::AlreadySettledExternally, false, None)
                                    } else {
                                        tokio::select! {
                                            join_res = &mut spawned => {
                                                let out = match join_res {
                                                    Ok(o) => o,
                                                    Err(err) => CompactionOutcome::Failed(AcpdError::Protocol(format!(
                                                        "compaction task aborted: {err}"
                                                    ))),
                                                };
                                                (out, false, None)
                                            }
                                            _ = &mut compaction_timeout_fut => {
                                                (
                                                    CompactionOutcome::Failed(AcpdError::Timeout(format!(
                                                        "session compaction timed out after {}ms",
                                                        compaction_timeout_opt
                                                            .map(|d| d.as_millis())
                                                            .unwrap_or_default()
                                                    ))),
                                                    true,
                                                    None,
                                                )
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    };
                    work_task = Some(spawned);
                    res_triple
                }
            }
        };

        // Close the `tokio::select!` tie-break window when `prompt.cancel` or `force_interrupt`
        // steer arrived concurrently with compaction RPC completion: never auto-continue after an
        // explicit interrupt.
        if !cancel_rx_closed && interrupted_by.is_none() {
            if let Ok(
                sig @ (CompactionInterrupt::UserCancelled | CompactionInterrupt::ForceSteer),
            ) = cancel_rx.try_recv()
            {
                interrupted_by = Some(sig);
            }
        }

        self.finish_compaction_settlement(
            session_id,
            my_compact_gen,
            &compact_entry_id,
            trigger,
            auto_continue,
            interrupted_by,
            tokens_before,
            outcome,
            need_abort_and_kill,
            work_task,
            &mut compact_guard,
        )
        .await
    }

    // Legacy complexity (67/25); split during P2 prompt refactor.
    #[allow(clippy::too_many_arguments, clippy::cognitive_complexity)]
    async fn finish_compaction_settlement(
        &self,
        session_id: &str,
        my_compact_gen: u64,
        compact_entry_id: &str,
        trigger: crate::acp::CompactionTrigger,
        auto_continue: bool,
        interrupted_by: Option<CompactionInterrupt>,
        tokens_before: Option<u64>,
        mut outcome: CompactionOutcome,
        need_abort_and_kill: bool,
        work_task: Option<tokio::task::JoinHandle<CompactionOutcome>>,
        compact_guard: &mut CompactionGuard,
    ) -> CompactionExit {
        if matches!(outcome, CompactionOutcome::AlreadySettledExternally) {
            if let Some(wt) = work_task {
                wt.abort();
            }
            compact_guard.disarm();
            return CompactionExit::Stop;
        }

        // Settle session state, detach any wedged live handle, atomically drain lingering
        // approvals under canonical `sessions -> approvals` lock order, and either hand off
        // directly into silent auto-continuation (preserving `active_turn_parent_target`) OR
        // emit the terminal `orchestration.child_completed` before releasing `sessions`.
        let mut live_to_kill: Option<LiveAgentHandle> = None;
        let mut drained_approvals: Vec<super::PendingApprovalEntry> = Vec::new();
        let mut auto_continue_next: Option<(QueuedPrompt, u64)> = None;
        let mut settled_peer_closed_eof = false;
        let mut settled_cancel_without_steer = false;
        let mut settled_locally = false;
        {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(session_id) {
                if sess.active_compaction_gen != Some(my_compact_gen) {
                    drop(map);
                    if need_abort_and_kill {
                        if let Some(wt) = work_task {
                            wt.abort();
                        }
                    }
                    compact_guard.disarm();
                    return CompactionExit::Stop;
                }
                settled_locally = true;
                let latched_interrupt = sess.compaction_interrupted.take();
                let effective_interrupt = match (interrupted_by, latched_interrupt) {
                    (Some(CompactionInterrupt::UserCancelled), _)
                    | (_, Some(CompactionInterrupt::UserCancelled)) => {
                        Some(CompactionInterrupt::UserCancelled)
                    }
                    (Some(sig), _) => Some(sig),
                    (_, Some(sig)) => Some(sig),
                    _ => None,
                };
                let was_interrupted = matches!(
                    effective_interrupt,
                    Some(CompactionInterrupt::UserCancelled | CompactionInterrupt::ForceSteer)
                );
                let was_user_cancelled = matches!(
                    effective_interrupt,
                    Some(CompactionInterrupt::UserCancelled)
                );
                let cancel_without_steer =
                    was_user_cancelled || (was_interrupted && sess.steer_buffer.is_empty());
                settled_cancel_without_steer = cancel_without_steer;
                // Check peer closed BEFORE normalizing `outcome`:
                // 1) If non-interrupted compaction failed due to EOF (`fail_all_pending` woke
                //    before `PeerEvent::Closed`), settle identically to `PeerEvent::Closed`.
                // 2) If an interrupted compaction (e.g. `force_interrupt` Steer) caused upstream
                //    to close the stream on `session/cancel`, still detach `sess.live` now so a
                //    trailing `PeerEvent::Closed` cannot kill the follow-up steered turn.
                let peer_already_closed = sess
                    .live
                    .as_ref()
                    .is_some_and(|l| l.client.peer().is_closed());
                let peer_closed_eof = !need_abort_and_kill
                    && !was_interrupted
                    && matches!(outcome, CompactionOutcome::Failed(_))
                    && peer_already_closed;
                // When an explicit cancel or `force_interrupt` steer was latched under `sessions`
                // before `client.cancel().await` returned, normalize an upstream cancellation RPC
                // error (e.g. `-32800`) to `Cancelled` so we never trip `auto_compact_halted`,
                // record a bogus `Failed` compaction milestone, or trigger fail-open continuation.
                if was_interrupted && matches!(outcome, CompactionOutcome::Failed(_)) {
                    outcome = CompactionOutcome::Cancelled;
                }
                settled_peer_closed_eof = peer_closed_eof;
                sess.active_compaction_gen = None;
                sess.active_compaction_cancel = None;
                sess.compacting = false;
                sess.compaction_started = false;
                sess.state.header.has_pending_permission = false;
                sess.state.header.has_pending_question = false;
                if need_abort_and_kill || peer_already_closed {
                    sess.state.acp_session_id = None;
                    live_to_kill = sess.detach_live();
                }
                if peer_closed_eof {
                    sess.telemetry.reset();
                    sess.pending_compaction = None;
                    sess.native_auto_compact_env_injected = false;
                    sess.mid_turn_auto_compact_streak = 0;
                    sess.foreground_yield_tx = None;
                    sess.detached_bg_wait_gen = None;
                    sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
                    sess.cancel_before_turn_start = false;
                }
                drained_approvals = self
                    .drain_pending_approvals_under_sessions_lock(session_id)
                    .await;
                match &outcome {
                    CompactionOutcome::Completed(_) => {
                        sess.auto_compact_halted = false;
                    }
                    CompactionOutcome::Failed(_)
                        if trigger == crate::acp::CompactionTrigger::Auto && !peer_closed_eof =>
                    {
                        sess.auto_compact_halted = true;
                    }
                    _ => {}
                }
                let captured_fallback_summary = {
                    let raw = std::mem::take(&mut sess.compaction_summary_buf);
                    let trimmed = raw.trim();
                    (!trimmed.is_empty()).then(|| trimmed.to_string())
                };
                let baseline_before = sess.compaction_tokens_before.take().or(tokens_before);
                let now = now_rfc3339();
                let raw_after =
                    (sess.state.usage.context_used > 0).then_some(sess.state.usage.context_used);
                // When synthesizing completion after a `/compact` fallback without a native upstream
                // `compaction_update`, omit `tokens_after` if the observed `usage_update` did not shrink
                // (typically the summarization prompt itself), avoiding a misleading "X -> larger Y" delta.
                let display_after = match (baseline_before, raw_after) {
                    (Some(before), Some(after)) if after >= before => None,
                    (_, after) => after,
                };
                // When compaction completed cleanly on a provider that does not emit a post-compaction
                // shrunk `usage_update` until the next prompt turn (e.g. `/compact` prompt fallback),
                // clear the stale pre-compaction occupancy and mark it pending refresh so the status
                // bar does not stay glowing red at the pre-compaction level.
                // Retain `baseline_before` as the anti-loop watermark so a non-shrinking provider
                // cannot immediately re-trigger back-to-back auto-compaction on the very next turn.
                let needs_pending_refresh = matches!(outcome, CompactionOutcome::Completed(_))
                    && baseline_before.is_some()
                    && display_after.is_none();
                if needs_pending_refresh {
                    sess.state.usage.context_used = 0;
                    sess.state.usage.context_usage_pending_refresh = true;
                    sess.last_auto_compacted_context_used = baseline_before;
                } else if let Some(cur) = raw_after {
                    // Advance the anti-loop watermark to the post-compaction `context_used` so the
                    // very next turn cannot immediately re-trigger back-to-back auto-compaction.
                    sess.last_auto_compacted_context_used = Some(cur);
                }
                // If upstream already emitted a terminal CompactionUpdate, only reconcile flag/usage.
                let still_in_progress = sess.state.entries.iter().rev().any(|e| {
                    matches!(
                        e,
                        crate::hub::TranscriptEntry::Compaction {
                            id,
                            status: crate::acp::CompactionStatus::InProgress,
                            ..
                        } if id == compact_entry_id
                    )
                });
                let mut ops = match &outcome {
                    CompactionOutcome::Completed(summary) if still_in_progress => {
                        sess.state.apply_compaction_transition(
                            Some(compact_entry_id),
                            Some(crate::acp::CompactionStatus::Completed),
                            trigger,
                            summary.clone().or(captured_fallback_summary),
                            baseline_before,
                            display_after,
                            None,
                            &now,
                        )
                    }
                    CompactionOutcome::Cancelled if still_in_progress => {
                        sess.state.apply_compaction_transition(
                            Some(compact_entry_id),
                            Some(crate::acp::CompactionStatus::Cancelled),
                            trigger,
                            None,
                            baseline_before,
                            display_after,
                            None,
                            &now,
                        )
                    }
                    CompactionOutcome::Failed(err) if still_in_progress => {
                        let detail = if peer_closed_eof {
                            "Agent connection closed unexpectedly.".to_string()
                        } else {
                            err.to_string()
                        };
                        sess.state.apply_compaction_transition(
                            Some(compact_entry_id),
                            Some(crate::acp::CompactionStatus::Failed),
                            trigger,
                            None,
                            baseline_before,
                            display_after,
                            Some(detail),
                            &now,
                        )
                    }
                    _ => {
                        if sess.state.usage.compaction_in_progress || needs_pending_refresh {
                            sess.state.usage.compaction_in_progress = false;
                            vec![TranscriptDeltaOp::UsageUpdate {
                                usage: sess.state.usage.clone(),
                            }]
                        } else {
                            Vec::new()
                        }
                    }
                };
                // Also sweep any stray open entries (e.g. `ToolCall` / streaming chunks emitted
                // during a `/compact` slash-prompt fallback) so zero entries stay `in_progress`
                // after compaction completes, cancels, or times out.
                let stray_status = match outcome {
                    CompactionOutcome::Completed(_) => crate::acp::ToolCallStatus::Completed,
                    _ => crate::acp::ToolCallStatus::Failed,
                };
                ops.extend(sess.state.finalize_all_open_entries(&now, stray_status));
                if need_abort_and_kill || peer_already_closed || sess.live.is_none() {
                    let _ = sess.semantic.on_agent_disconnected();
                } else {
                    let stop_reason = match outcome {
                        CompactionOutcome::Completed(_) => StopReason::EndTurn,
                        _ => StopReason::Cancelled,
                    };
                    let _ = sess.semantic.on_turn_settled(stop_reason);
                }
                if sess.semantic.take_background_dirty() {
                    ops.push(sess.background_tasks_replace_op());
                }
                if cancel_without_steer && !peer_closed_eof {
                    // Defense-in-depth: guarantee `pop_next_after_compaction` can never start
                    // buffered steer or queued prompts after an explicit user cancel or empty
                    // `force_interrupt` steer cancellation.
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
                }
                if peer_closed_eof {
                    if sess.state.usage.live_tps.take().is_some()
                        && !ops
                            .iter()
                            .any(|op| matches!(op, TranscriptDeltaOp::UsageUpdate { .. }))
                    {
                        ops.push(TranscriptDeltaOp::UsageUpdate {
                            usage: sess.state.usage.clone(),
                        });
                    }
                    if sess.steer_phase != SteerPhase::Idle || !sess.steer_buffer.is_empty() {
                        sess.steer_buffer.clear();
                        sess.steer_phase = SteerPhase::Idle;
                        ops.push(sess.steer_state_update_op());
                    }
                    if !sess.queued_prompts.is_empty() && !sess.is_queue_paused {
                        sess.is_queue_paused = true;
                        sess.queue_pause_reason = Some("error".to_string());
                        ops.push(sess.queue_replace_op());
                    }
                    sess.state.header.status = SessionStatus::Error;
                    sess.state.header.activity_state = AgentActivityState::Error;
                    sess.state.header.updated_at = Some(now.clone());
                    ops.push(TranscriptDeltaOp::StatusUpdate {
                        status: SessionStatus::Error,
                        activity_state: AgentActivityState::Error,
                        detail: Some("Agent connection closed unexpectedly.".to_string()),
                        last_stop_reason: None,
                    });
                }
                // Transition out of compaction status before evaluating atomic auto-continue.
                let was_active_status = !peer_closed_eof
                    && matches!(
                        sess.state.header.status,
                        SessionStatus::Connecting
                            | SessionStatus::Running
                            | SessionStatus::NeedsPermission
                    );
                if was_active_status {
                    sess.state.header.status = SessionStatus::Idle;
                    sess.state.header.activity_state = AgentActivityState::Idle;
                    sess.state.header.has_pending_permission = false;
                    sess.state.header.has_pending_question = false;
                }

                // Fail-open atomic continuation handoff: when a mid-turn auto-compaction
                // interrupted an in-flight turn (`auto_continue == true`) and settled as
                // `Completed` or `Failed` (with `auto_compact_halted = true` preventing deadloop),
                // reserve the silent continuation turn under this same lock so no concurrent
                // command or cancel can wedge the gap and `active_turn_parent_target` transfers
                // cleanly into the resumed turn.
                let compact_completed = matches!(outcome, CompactionOutcome::Completed(_));
                let compact_failed = matches!(outcome, CompactionOutcome::Failed(_));
                let should_auto_continue = auto_continue
                    && !was_interrupted
                    && !peer_closed_eof
                    && sess.steer_buffer.is_empty()
                    && sess.state.header.status == SessionStatus::Idle
                    && (compact_completed || (compact_failed && sess.auto_compact_halted));

                let mut auto_fx = None;
                if should_auto_continue {
                    let auto_item = if compact_completed {
                        QueuedPrompt::auto_continue_after_compaction()
                    } else {
                        QueuedPrompt::auto_continue_after_compaction_failure()
                    };
                    if let Some((next_gen, fx)) = self.reserve_turn_on_session(sess, &auto_item) {
                        sess.mid_turn_auto_compact_streak =
                            sess.mid_turn_auto_compact_streak.saturating_add(1);
                        sess.state.header.activity_state = AgentActivityState::Thinking;
                        ops.push(TranscriptDeltaOp::StatusUpdate {
                            status: sess.state.header.status,
                            activity_state: AgentActivityState::Thinking,
                            detail: None,
                            last_stop_reason: None,
                        });
                        auto_continue_next = Some((auto_item, next_gen));
                        auto_fx = Some(fx);
                    }
                }

                let child_completed = if auto_continue_next.is_none() {
                    if was_active_status {
                        ops.push(TranscriptDeltaOp::StatusUpdate {
                            status: SessionStatus::Idle,
                            activity_state: AgentActivityState::Idle,
                            detail: None,
                            last_stop_reason: None,
                        });
                    }
                    if peer_closed_eof {
                        self.take_child_completed_event(
                            sess,
                            ChildCompletionStatus::Failed,
                            Some("Agent connection closed unexpectedly."),
                            &now,
                        )
                    } else if auto_continue {
                        let (status, summary) = match &outcome {
                            CompactionOutcome::Failed(err)
                                if !was_interrupted && sess.steer_buffer.is_empty() =>
                            {
                                (ChildCompletionStatus::Failed, err.to_string())
                            }
                            _ => (
                                ChildCompletionStatus::Cancelled,
                                "Turn cancelled.".to_string(),
                            ),
                        };
                        self.take_child_completed_event(sess, status, Some(&summary), &now)
                    } else {
                        None
                    }
                } else {
                    None
                };

                self.emit_ops_immediately(session_id, sess, ops);
                if let Some(ev) = child_completed {
                    self.emit_and_deliver_child_completed_locked(&mut map, ev);
                }
                if let Some(fx) = auto_fx {
                    self.apply_reserved_turn_effects_locked(&mut map, session_id, fx);
                }
            }
        }
        let mut auto_turn_guard = auto_continue_next
            .as_ref()
            .map(|(_, next_gen)| TurnGuard::new(self.clone(), session_id.to_string(), *next_gen));
        compact_guard.disarm();
        if !drained_approvals.is_empty() {
            self.finish_cancelled_approvals(drained_approvals).await;
        }
        if settled_peer_closed_eof {
            self.cancel_pending_hooks_for_session(session_id).await;
        }
        if need_abort_and_kill {
            if let Some(wt) = work_task {
                wt.abort();
            }
        }
        if let Some(live) = live_to_kill {
            close_live_handle(live).await;
        }
        if let Some(mut guard) = auto_turn_guard.take() {
            guard.disarm();
        }
        if let Some((item, next_gen)) = auto_continue_next {
            CompactionExit::AutoContinue(Box::new(item), next_gen)
        } else if !settled_locally || settled_peer_closed_eof || settled_cancel_without_steer {
            CompactionExit::Stop
        } else {
            CompactionExit::PopNext
        }
    }

    /// Settles an early `UserCancelled` or `ForceSteer` interrupt during Step 2 (`ensure_connected`)
    /// or Step 2.5 (`config_overrides`), atomically draining pending approvals, consuming any
    /// scheduled `pending_compaction` (so it can never strand on `Idle`), executing scheduled
    /// compaction when `ForceSteer` triggered it, and returning the next reserved prompt (if any).
    // Legacy complexity (27/25); split during P2 prompt refactor.
    #[allow(clippy::cognitive_complexity)]
    async fn settle_early_turn_interrupt(
        &self,
        session_id: &str,
        my_gen: u64,
        interrupt: TurnInterrupt,
        detach_live: bool,
    ) -> Option<(QueuedPrompt, u64)> {
        let force_steer = matches!(interrupt, TurnInterrupt::ForceSteer);
        let (live_to_kill, steered_next, scheduled_compaction, drained_approvals) = {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(session_id) {
                if sess.active_turn_gen != my_gen {
                    (None, None, None, Vec::new())
                } else {
                    let live = if detach_live {
                        sess.state.acp_session_id = None;
                        sess.detach_live()
                    } else {
                        None
                    };
                    sess.active_turn_cancel = None;
                    sess.foreground_yield_tx = None;
                    sess.detached_bg_wait_gen = None;
                    sess.cancel_before_turn_start = false;
                    sess.state.header.has_pending_permission = false;
                    sess.state.header.has_pending_question = false;
                    let pending_compact = sess.pending_compaction.take();
                    let now = now_rfc3339();
                    let child_completed = self.take_child_completed_event(
                        sess,
                        ChildCompletionStatus::Cancelled,
                        Some("Turn cancelled."),
                        &now,
                    );
                    let cancel_res = SessionPromptResult {
                        stop_reason: StopReason::Cancelled,
                        usage: None,
                        meta: None,
                    };
                    let mut ops = if detach_live {
                        // Peer was detached & killed (suppressing `PeerEvent::Closed`), so
                        // finalize ALL open entries including killed background daemons.
                        let ops = sess.state.apply_turn_result(&cancel_res, &now, None);
                        let _ = sess.semantic.on_agent_disconnected();
                        ops
                    } else {
                        let bg_ids = sess.semantic.background_tool_call_ids().clone();
                        let ops = sess.state.apply_turn_result_with_background(
                            &cancel_res,
                            &now,
                            None,
                            &bg_ids,
                        );
                        let _ = sess.semantic.on_turn_settled(StopReason::Cancelled);
                        ops
                    };
                    if sess.semantic.take_background_dirty() {
                        ops.push(sess.background_tasks_replace_op());
                    }
                    let mut popped = if force_steer
                        && !sess.steer_buffer.is_empty()
                        && sess.steer_phase == SteerPhase::Cancelling
                    {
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
                    let scheduled_compaction = if force_steer {
                        pending_compact.and_then(|pc| {
                            if pc.cancelling
                                && !sess.compacting
                                && (popped.is_none()
                                    || pc.trigger == crate::acp::CompactionTrigger::Manual)
                            {
                                if let Some(steered) = popped.take() {
                                    sess.steer_buffer.push_front(steered);
                                    ops.push(sess.steer_state_update_op());
                                }
                                try_reserve_compaction(sess).map(|reservation| (pc, reservation))
                            } else {
                                None
                            }
                        })
                    } else {
                        None
                    };
                    let (steered, steered_fx) = match popped {
                        Some(item_s) => match self.reserve_turn_on_session(sess, &item_s) {
                            Some((next_gen, fx)) => (Some((item_s, next_gen)), Some(fx)),
                            None => {
                                sess.steer_buffer.push_front(item_s);
                                ops.push(sess.steer_state_update_op());
                                if scheduled_compaction.is_none() {
                                    sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
                                }
                                (None, None)
                            }
                        },
                        None => {
                            if scheduled_compaction.is_none() {
                                sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
                            }
                            (None, None)
                        }
                    };
                    self.emit_ops_immediately(session_id, sess, ops);
                    if let Some(ev) = child_completed {
                        self.emit_and_deliver_child_completed_locked(&mut map, ev);
                    }
                    if let Some(fx) = steered_fx {
                        self.apply_reserved_turn_effects_locked(&mut map, session_id, fx);
                    }
                    let drained = self
                        .drain_pending_approvals_under_sessions_lock(session_id)
                        .await;
                    (live, steered, scheduled_compaction, drained)
                }
            } else {
                (None, None, None, Vec::new())
            }
        };
        if !drained_approvals.is_empty() {
            self.finish_cancelled_approvals(drained_approvals).await;
        }
        if let Some(live) = live_to_kill {
            close_live_handle(live).await;
        }
        let mut next_after = steered_next;
        if let Some((pc, reservation)) = scheduled_compaction {
            if matches!(
                self.execute_session_compaction(
                    session_id,
                    pc.instructions,
                    pc.trigger,
                    false,
                    Some(reservation),
                )
                .await,
                CompactionExit::PopNext
            ) && next_after.is_none()
            {
                next_after = self.pop_next_after_compaction(session_id).await;
            }
        }
        next_after
    }

    /// Detaches and returns the session's live upstream handle under lock ONLY if
    /// `active_turn_gen == expected_turn_gen`, preventing a late-waking turn from killing a newer
    /// turn's live connection.
    async fn detach_live_handle_if_gen(
        &self,
        session_id: &str,
        expected_turn_gen: u64,
    ) -> Option<LiveAgentHandle> {
        let mut map = self.inner.sessions.lock().await;
        let sess = map.get_mut(session_id)?;
        if sess.active_turn_gen != expected_turn_gen {
            return None;
        }
        sess.state.acp_session_id = None;
        sess.detach_live()
    }

    /// Applies a map of `(configId -> value)` overrides onto a live ACP session cleanly
    /// at a turn boundary without disrupting running turns (ADR-0002).
    async fn apply_config_map_for_turn(
        &self,
        session_id: &str,
        client: &crate::client::AcpClient,
        acp_sid: &str,
        overrides: &BTreeMap<String, String>,
    ) {
        let bypass_mode_id = self
            .inner
            .config
            .host_policy
            .bypass_permissions_mode_id
            .as_str();
        let rpc_timeout = self.inner.config.runtime.timeouts.control_rpc;
        for (config_id, value) in overrides {
            if config_id == "mode" && value == bypass_mode_id {
                let mut map = self.inner.sessions.lock().await;
                if let Some(sess) = map.get_mut(session_id) {
                    sess.bypass_permissions = true;
                    sess.state.header.current_mode_id = Some(bypass_mode_id.to_string());
                }
                continue;
            }
            let set_res = match tokio::time::timeout(
                rpc_timeout,
                client.set_config_option(acp_sid, config_id, value),
            )
            .await
            {
                Ok(r) => r,
                Err(_) => continue,
            };
            match set_res {
                Ok(res) => {
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(session_id) {
                        if sess.deferred_config_updates.get(config_id) == Some(value) {
                            sess.deferred_config_updates.remove(config_id);
                        }
                        let now = now_rfc3339();
                        let ops = sess.state.apply_update(
                            &crate::acp::ParsedSessionUpdate::ConfigOptionUpdate {
                                config_options: res.config_options,
                            },
                            &now,
                        );
                        self.push_ops_and_maybe_flush(sess, ops);
                    }
                }
                Err(err) if err.is_method_not_found() => {
                    if config_id == "model" {
                        let _ = tokio::time::timeout(rpc_timeout, client.set_model(acp_sid, value))
                            .await;
                    } else if config_id == "mode" {
                        let _ = tokio::time::timeout(rpc_timeout, client.set_mode(acp_sid, value))
                            .await;
                    }
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(session_id) {
                        if sess.deferred_config_updates.get(config_id) == Some(value) {
                            sess.deferred_config_updates.remove(config_id);
                        }
                    }
                }
                Err(_) => {}
            }
        }
    }

    pub(super) async fn mark_session_error_if_gen(
        &self,
        session_id: &str,
        expected_turn_gen: Option<u64>,
        message: String,
    ) {
        let mut map = self.inner.sessions.lock().await;
        let Some(sess) = map.get_mut(session_id) else {
            return;
        };
        if let Some(gen) = expected_turn_gen {
            if sess.active_turn_gen != gen {
                return;
            }
        }
        sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
        sess.active_turn_cancel = None;
        sess.foreground_yield_tx = None;
        sess.detached_bg_wait_gen = None;
        sess.cancel_before_turn_start = false;
        sess.replaying_load = false;
        let now = now_rfc3339();
        let child_completed = self.take_child_completed_event(
            sess,
            ChildCompletionStatus::Failed,
            Some(&message),
            &now,
        );
        let mut ops = if sess.live.is_none() {
            // No live peer remains (e.g. forced timeout disconnect or failed connect), so
            // finalize ALL open entries including killed background daemons.
            let ops = sess
                .state
                .finalize_all_open_entries(&now, crate::acp::ToolCallStatus::Failed);
            let _ = sess.semantic.on_agent_disconnected();
            ops
        } else {
            let bg_ids = sess.semantic.background_tool_call_ids().clone();
            let ops = sess.state.finalize_open_entries_excluding(
                &now,
                crate::acp::ToolCallStatus::Failed,
                &bg_ids,
            );
            sess.state.clear_turn_completed_assistant_id();
            let _ = sess
                .semantic
                .on_turn_settled(crate::acp::StopReason::Cancelled);
            ops
        };
        if sess.semantic.take_background_dirty() {
            ops.push(sess.background_tasks_replace_op());
        }
        if sess.steer_phase != SteerPhase::Idle || !sess.steer_buffer.is_empty() {
            sess.steer_buffer.clear();
            sess.steer_phase = SteerPhase::Idle;
            ops.push(sess.steer_state_update_op());
        }
        sess.telemetry.reset();
        sess.pending_compaction = None;
        sess.mid_turn_auto_compact_streak = 0;
        if sess.state.usage.live_tps.take().is_some() {
            ops.push(TranscriptDeltaOp::UsageUpdate {
                usage: sess.state.usage.clone(),
            });
        }
        sess.state.header.status = SessionStatus::Error;
        sess.state.header.activity_state = AgentActivityState::Error;
        sess.state.header.has_pending_permission = false;
        sess.state.header.has_pending_question = false;
        sess.state.header.updated_at = Some(now);
        ops.push(TranscriptDeltaOp::StatusUpdate {
            status: SessionStatus::Error,
            activity_state: AgentActivityState::Error,
            detail: Some(message),
            last_stop_reason: None,
        });
        if !sess.queued_prompts.is_empty() {
            sess.is_queue_paused = true;
            sess.queue_pause_reason = Some("error".to_string());
            ops.push(sess.queue_replace_op());
        }
        self.push_ops_and_maybe_flush(sess, ops);
        if let Some(batch) = sess.coalescer.flush(session_id, sess.state.next_seq()) {
            sess.delta_ring.push(batch.clone());
            self.emit_delta(batch);
        }
        // Drain matching approvals atomically under the canonical `sessions` -> `approvals` lock
        // order so an immediately starting Turn 2 on a still-hot connection cannot have its new
        // approval cancelled by Turn 1's error cleanup.
        let drained_approvals = self
            .drain_pending_approvals_under_sessions_lock(session_id)
            .await;
        drop(map);
        if !drained_approvals.is_empty() {
            self.finish_cancelled_approvals(drained_approvals).await;
        }
        if let Some(ev) = child_completed {
            self.emit_and_deliver_child_completed(ev).await;
        }
    }
}

/// Converts Hub Protocol v1 `ComposerAttachment` payloads on `prompt.send` into ACP
/// [`ContentBlock`] items when the sender (such as `polyglot-web`) does not pre-build `blocks`.
// Legacy complexity (27/25); split during P2 prompt refactor.
#[allow(clippy::cognitive_complexity)]
pub(super) fn build_blocks_from_attachments(
    prompt: &str,
    attachments: &[PromptAttachmentInput],
    max_inline_image_bytes: u64,
    policy: &HostPolicy,
) -> Vec<ContentBlock> {
    let mut blocks = Vec::new();
    let mut context_notes = Vec::new();

    for att in attachments {
        match att.kind {
            ComposerAttachmentKind::Image => {
                if let Some(raw_b64) = att
                    .bytes_base64
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let (parsed_mime, data) = if let Some(rest) = raw_b64.strip_prefix("data:") {
                        if let Some((header, payload)) = rest.split_once(',') {
                            let mime = header
                                .split(';')
                                .next()
                                .map(str::trim)
                                .filter(|m| !m.is_empty())
                                .map(str::to_string);
                            (mime, payload.trim().to_string())
                        } else {
                            (None, raw_b64.to_string())
                        }
                    } else {
                        (None, raw_b64.to_string())
                    };
                    if !data.is_empty() {
                        let sniffed_mime = {
                            let clean_prefix: String = data
                                .chars()
                                .filter(|c| !c.is_ascii_whitespace())
                                .take(24)
                                .collect();
                            let aligned_len = (clean_prefix.len() / 4) * 4;
                            if aligned_len >= 4 {
                                crate::transfer::base64_decode(&clean_prefix[..aligned_len])
                                    .ok()
                                    .and_then(|bytes| {
                                        crate::transfer::sniff_image_mime_type(&bytes)
                                    })
                                    .map(str::to_string)
                            } else {
                                None
                            }
                        };
                        let mime_type = sniffed_mime
                            .or_else(|| {
                                att.mime_type
                                    .as_deref()
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .map(str::to_string)
                            })
                            .or(parsed_mime)
                            .unwrap_or_else(|| "image/png".to_string());
                        blocks.push(ContentBlock::Image {
                            data,
                            mime_type,
                            uri: None,
                        });
                        continue;
                    }
                }
                if let Some(raw_path) = att
                    .path
                    .as_deref()
                    .or(att.relative_path.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let path = std::path::Path::new(raw_path);
                    let mime_type = att
                        .mime_type
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .unwrap_or_else(|| crate::transfer::infer_mime_type(raw_path).to_string());
                    let file_uri = crate::transfer::path_to_file_uri(raw_path);
                    if let Ok(meta) = std::fs::metadata(path) {
                        if meta.is_file() && meta.len() <= max_inline_image_bytes {
                            if let Ok(bytes) = std::fs::read(path) {
                                let resolved_mime = crate::transfer::sniff_image_mime_type(&bytes)
                                    .map(str::to_string)
                                    .unwrap_or(mime_type);
                                blocks.push(ContentBlock::Image {
                                    data: crate::transfer::base64_encode(&bytes),
                                    mime_type: resolved_mime,
                                    uri: Some(file_uri),
                                });
                                continue;
                            }
                        }
                    }
                    blocks.push(ContentBlock::ResourceLink {
                        uri: file_uri,
                        name: att.display_name.clone(),
                        title: None,
                        description: Some("Staged image attachment".to_string()),
                        mime_type: Some(mime_type),
                        size: att.byte_size,
                    });
                    continue;
                }
                context_notes.push(format!("[Attached image: {}]", att.display_name));
            }
            ComposerAttachmentKind::File | ComposerAttachmentKind::Folder => {
                if let Some(raw_path) = att
                    .path
                    .as_deref()
                    .or(att.relative_path.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let uri = crate::transfer::path_to_file_uri(raw_path);
                    let name = att
                        .relative_path
                        .as_deref()
                        .unwrap_or(&att.display_name)
                        .to_string();
                    blocks.push(ContentBlock::ResourceLink {
                        uri,
                        name,
                        title: None,
                        description: if att.kind == ComposerAttachmentKind::Folder {
                            Some("Workspace folder reference".to_string())
                        } else {
                            None
                        },
                        mime_type: att.mime_type.clone(),
                        size: att.byte_size,
                    });
                }
            }
            ComposerAttachmentKind::Quote => {
                if let Some(quoted) = att
                    .quoted_text
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let mut attrs = Vec::new();
                    if let Some(sid) = att.source_session_id.as_deref().filter(|s| !s.is_empty()) {
                        attrs.push(format!("session_id=\"{sid}\""));
                    }
                    if let Some(eid) = att.source_entry_id.as_deref().filter(|s| !s.is_empty()) {
                        attrs.push(format!("entry_id=\"{eid}\""));
                    }
                    if att.source_entry_ids.len() > 1 {
                        attrs.push(format!("entry_ids=\"{}\"", att.source_entry_ids.join(",")));
                    }
                    match (att.turn_index, att.end_turn_index) {
                        (Some(start), Some(end)) if start > 0 && end > start => {
                            attrs.push(format!("turns=\"{start}-{end}\""));
                        }
                        (Some(turn), _) if turn > 0 => {
                            attrs.push(format!("turn=\"{turn}\""));
                        }
                        _ => {}
                    }
                    if let Some(agent) = att.agent_id.as_deref().filter(|s| !s.is_empty()) {
                        attrs.push(format!("agent=\"{agent}\""));
                    }
                    let mut block = policy.format_quote_block(&attrs, quoted);
                    if let Some(comment) = att
                        .comment
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        block.push_str(&format!("\nComment: {comment}"));
                    }
                    context_notes.push(block);
                }
            }
            ComposerAttachmentKind::Session => {
                if let Some(sid) = att.source_session_id.as_deref().filter(|s| !s.is_empty()) {
                    context_notes.push(format!(
                        "[Referenced Session: {} (id={sid})]",
                        att.display_name
                    ));
                } else {
                    context_notes.push(format!("[Referenced Session: {}]", att.display_name));
                }
            }
        }
    }

    let trimmed_prompt = prompt.trim();
    let final_text = if context_notes.is_empty() {
        trimmed_prompt.to_string()
    } else if trimmed_prompt.is_empty() {
        context_notes.join("\n\n")
    } else {
        format!("{}\n\n{trimmed_prompt}", context_notes.join("\n\n"))
    };

    if !final_text.is_empty() || blocks.is_empty() {
        blocks.insert(0, ContentBlock::Text { text: final_text });
    }
    blocks
}

/// Closes the JSON-RPC peer and terminates any owned subprocess tree for a detached handle.
async fn close_live_handle(mut live: LiveAgentHandle) {
    live.client.close().await;
    if let Some(mut child) = live.child.take() {
        child.kill_tree().await;
    }
}

/// Generation-checked RAII safety guard guaranteeing `sess.compacting` and active compaction
/// state are always released if `execute_session_compaction` panics or is externally aborted.
struct CompactionGuard {
    engine: AcpdEngine,
    session_id: String,
    my_gen: u64,
    armed: bool,
}

impl CompactionGuard {
    fn new(engine: AcpdEngine, session_id: String, my_gen: u64) -> Self {
        Self {
            engine,
            session_id,
            my_gen,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

enum CompactionOutcome {
    Completed(Option<String>),
    Cancelled,
    Failed(AcpdError),
    AlreadySettledExternally,
}

impl Drop for CompactionGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Ok(mut map) = self.engine.inner.sessions.try_lock() {
            let (owned, child_ev) = map
                .get_mut(&self.session_id)
                .map(|sess| {
                    cleanup_aborted_compaction(&self.engine, &self.session_id, self.my_gen, sess)
                })
                .unwrap_or((false, None));
            if let Some(ev) = child_ev {
                if tokio::runtime::Handle::try_current().is_ok() {
                    self.engine
                        .emit_and_deliver_child_completed_locked(&mut map, ev);
                }
            }
            if owned {
                if let Ok(mut approvals) = self.engine.inner.approvals.try_lock() {
                    let keys: Vec<String> = approvals
                        .iter()
                        .filter(|(_, entry)| entry.event.session_id == self.session_id)
                        .map(|(k, _)| k.clone())
                        .collect();
                    let drained: Vec<super::PendingApprovalEntry> = keys
                        .into_iter()
                        .filter_map(|k| approvals.remove(&k))
                        .collect();
                    drop(approvals);
                    drop(map);
                    if !drained.is_empty() {
                        if let Ok(handle) = tokio::runtime::Handle::try_current() {
                            let eng = self.engine.clone();
                            handle.spawn(async move {
                                eng.finish_cancelled_approvals(drained).await;
                            });
                        }
                    }
                    return;
                }
                // `approvals` lock was briefly contended: only drain if no newer active turn or
                // compaction has started by the time we re-acquire `sessions -> approvals`.
                drop(map);
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let eng = self.engine.clone();
                    let sid = self.session_id.clone();
                    handle.spawn(async move {
                        let drained = {
                            let map = eng.inner.sessions.lock().await;
                            let still_settled = map.get(&sid).map_or(true, |s| {
                                !s.compacting
                                    && !matches!(
                                        s.state.header.status,
                                        SessionStatus::Connecting
                                            | SessionStatus::Running
                                            | SessionStatus::NeedsPermission
                                    )
                            });
                            if still_settled {
                                eng.drain_pending_approvals_under_sessions_lock(&sid).await
                            } else {
                                Vec::new()
                            }
                        };
                        if !drained.is_empty() {
                            eng.finish_cancelled_approvals(drained).await;
                        }
                    });
                }
            }
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let engine = self.engine.clone();
            let sid = self.session_id.clone();
            let my_gen = self.my_gen;
            handle.spawn(async move {
                let drained = {
                    let mut map = engine.inner.sessions.lock().await;
                    let (owned, child_ev) = map
                        .get_mut(&sid)
                        .map(|sess| cleanup_aborted_compaction(&engine, &sid, my_gen, sess))
                        .unwrap_or((false, None));
                    if let Some(ev) = child_ev {
                        engine.emit_and_deliver_child_completed_locked(&mut map, ev);
                    }
                    if owned {
                        engine
                            .drain_pending_approvals_under_sessions_lock(&sid)
                            .await
                    } else {
                        Vec::new()
                    }
                };
                if !drained.is_empty() {
                    engine.finish_cancelled_approvals(drained).await;
                }
            });
        }
    }
}

fn cleanup_aborted_compaction(
    engine: &AcpdEngine,
    sid: &str,
    my_gen: u64,
    sess: &mut ManagedSession,
) -> (bool, Option<ChildCompletedEvent>) {
    if sess.active_compaction_gen != Some(my_gen) {
        return (false, None);
    }
    sess.active_compaction_gen = None;
    sess.active_compaction_cancel = None;
    sess.compacting = false;
    sess.compaction_started = false;
    sess.compaction_interrupted = None;
    sess.mid_turn_auto_compact_streak = 0;
    sess.replaying_load = false;
    sess.compaction_summary_buf.clear();
    sess.compaction_tokens_before = None;
    sess.state.usage.compaction_in_progress = false;
    let now = now_rfc3339();
    let child_completed = engine.take_child_completed_event(
        sess,
        ChildCompletionStatus::Failed,
        Some("Session compaction terminated unexpectedly."),
        &now,
    );
    let mut ops = sess
        .state
        .finalize_all_open_entries(&now, crate::acp::ToolCallStatus::Failed);
    let _ = sess
        .semantic
        .on_turn_settled(crate::acp::StopReason::Cancelled);
    if sess.semantic.take_background_dirty() {
        ops.push(sess.background_tasks_replace_op());
    }
    if sess.steer_phase != SteerPhase::Idle || !sess.steer_buffer.is_empty() {
        sess.steer_buffer.clear();
        sess.steer_phase = SteerPhase::Idle;
        ops.push(sess.steer_state_update_op());
    }
    let _ = sess.state.usage.live_tps.take();
    if matches!(
        sess.state.header.status,
        SessionStatus::Connecting | SessionStatus::Running | SessionStatus::NeedsPermission
    ) {
        sess.state.header.status = SessionStatus::Error;
        sess.state.header.activity_state = AgentActivityState::Error;
        sess.state.header.has_pending_permission = false;
        sess.state.header.has_pending_question = false;
        sess.state.header.updated_at = Some(now);
        ops.push(TranscriptDeltaOp::StatusUpdate {
            status: SessionStatus::Error,
            activity_state: AgentActivityState::Error,
            detail: Some("Session compaction terminated unexpectedly.".to_string()),
            last_stop_reason: None,
        });
    }
    if !sess.queued_prompts.is_empty() && !sess.is_queue_paused {
        sess.is_queue_paused = true;
        sess.queue_pause_reason = Some("error".to_string());
        ops.push(sess.queue_replace_op());
    }
    ops.push(TranscriptDeltaOp::UsageUpdate {
        usage: sess.state.usage.clone(),
    });
    engine.push_ops_and_maybe_flush(sess, ops);
    if let Some(batch) = sess.coalescer.flush(sid, sess.state.next_seq()) {
        sess.delta_ring.push(batch.clone());
        engine.emit_delta(batch);
    }
    (true, child_completed)
}

/// Generation-checked RAII safety guard guaranteeing foreground turn status is always released
/// if `run_prompt_turn` panics or is externally aborted.
struct TurnGuard {
    engine: AcpdEngine,
    session_id: String,
    my_gen: u64,
    armed: bool,
}

impl TurnGuard {
    fn new(engine: AcpdEngine, session_id: String, my_gen: u64) -> Self {
        Self {
            engine,
            session_id,
            my_gen,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TurnGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Ok(mut map) = self.engine.inner.sessions.try_lock() {
            let (owned, child_ev) = map
                .get_mut(&self.session_id)
                .map(|sess| cleanup_aborted_turn(&self.engine, &self.session_id, self.my_gen, sess))
                .unwrap_or((false, None));
            if let Some(ev) = child_ev {
                if tokio::runtime::Handle::try_current().is_ok() {
                    self.engine
                        .emit_and_deliver_child_completed_locked(&mut map, ev);
                }
            }
            if owned {
                if let Ok(mut approvals) = self.engine.inner.approvals.try_lock() {
                    let keys: Vec<String> = approvals
                        .iter()
                        .filter(|(_, entry)| entry.event.session_id == self.session_id)
                        .map(|(k, _)| k.clone())
                        .collect();
                    let drained: Vec<super::PendingApprovalEntry> = keys
                        .into_iter()
                        .filter_map(|k| approvals.remove(&k))
                        .collect();
                    drop(approvals);
                    drop(map);
                    if !drained.is_empty() {
                        if let Ok(handle) = tokio::runtime::Handle::try_current() {
                            let eng = self.engine.clone();
                            handle.spawn(async move {
                                eng.finish_cancelled_approvals(drained).await;
                            });
                        }
                    }
                    return;
                }
                drop(map);
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let eng = self.engine.clone();
                    let sid = self.session_id.clone();
                    handle.spawn(async move {
                        let drained = {
                            let map = eng.inner.sessions.lock().await;
                            let still_settled = map.get(&sid).map_or(true, |s| {
                                !s.compacting
                                    && !matches!(
                                        s.state.header.status,
                                        SessionStatus::Connecting
                                            | SessionStatus::Running
                                            | SessionStatus::NeedsPermission
                                    )
                            });
                            if still_settled {
                                eng.drain_pending_approvals_under_sessions_lock(&sid).await
                            } else {
                                Vec::new()
                            }
                        };
                        if !drained.is_empty() {
                            eng.finish_cancelled_approvals(drained).await;
                        }
                    });
                }
            }
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let engine = self.engine.clone();
            let sid = self.session_id.clone();
            let my_gen = self.my_gen;
            handle.spawn(async move {
                let drained = {
                    let mut map = engine.inner.sessions.lock().await;
                    let (owned, child_ev) = map
                        .get_mut(&sid)
                        .map(|sess| cleanup_aborted_turn(&engine, &sid, my_gen, sess))
                        .unwrap_or((false, None));
                    if let Some(ev) = child_ev {
                        engine.emit_and_deliver_child_completed_locked(&mut map, ev);
                    }
                    if owned {
                        engine
                            .drain_pending_approvals_under_sessions_lock(&sid)
                            .await
                    } else {
                        Vec::new()
                    }
                };
                if !drained.is_empty() {
                    engine.finish_cancelled_approvals(drained).await;
                }
            });
        }
    }
}

fn cleanup_aborted_turn(
    engine: &AcpdEngine,
    sid: &str,
    my_gen: u64,
    sess: &mut ManagedSession,
) -> (bool, Option<ChildCompletedEvent>) {
    if sess.active_turn_gen != my_gen {
        return (false, None);
    }
    sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
    sess.active_turn_cancel = None;
    sess.foreground_yield_tx = None;
    sess.detached_bg_wait_gen = None;
    sess.cancel_before_turn_start = false;
    sess.replaying_load = false;
    sess.pending_compaction = None;
    sess.mid_turn_auto_compact_streak = 0;
    sess.telemetry.reset();
    let now = now_rfc3339();
    let child_completed = engine.take_child_completed_event(
        sess,
        ChildCompletionStatus::Failed,
        Some("Prompt turn terminated unexpectedly."),
        &now,
    );
    let mut ops = sess
        .state
        .finalize_all_open_entries(&now, crate::acp::ToolCallStatus::Failed);
    let _ = sess
        .semantic
        .on_turn_settled(crate::acp::StopReason::Cancelled);
    if sess.semantic.take_background_dirty() {
        ops.push(sess.background_tasks_replace_op());
    }
    if sess.steer_phase != SteerPhase::Idle || !sess.steer_buffer.is_empty() {
        sess.steer_buffer.clear();
        sess.steer_phase = SteerPhase::Idle;
        ops.push(sess.steer_state_update_op());
    }
    if sess.state.usage.live_tps.take().is_some() {
        ops.push(TranscriptDeltaOp::UsageUpdate {
            usage: sess.state.usage.clone(),
        });
    }
    if matches!(
        sess.state.header.status,
        SessionStatus::Connecting | SessionStatus::Running | SessionStatus::NeedsPermission
    ) {
        sess.state.header.status = SessionStatus::Error;
        sess.state.header.activity_state = AgentActivityState::Error;
        sess.state.header.has_pending_permission = false;
        sess.state.header.has_pending_question = false;
        sess.state.header.updated_at = Some(now);
        ops.push(TranscriptDeltaOp::StatusUpdate {
            status: SessionStatus::Error,
            activity_state: AgentActivityState::Error,
            detail: Some("Prompt turn terminated unexpectedly.".to_string()),
            last_stop_reason: None,
        });
    }
    if !sess.queued_prompts.is_empty() && !sess.is_queue_paused {
        sess.is_queue_paused = true;
        sess.queue_pause_reason = Some("error".to_string());
        ops.push(sess.queue_replace_op());
    }
    engine.push_ops_and_maybe_flush(sess, ops);
    if let Some(batch) = sess.coalescer.flush(sid, sess.state.next_seq()) {
        sess.delta_ring.push(batch.clone());
        engine.emit_delta(batch);
    }
    (true, child_completed)
}

/// Atomically reserves session-exclusive compaction ownership under the `sessions` lock,
/// stamping `compaction_gen`, `active_compaction_gen`, and `active_compaction_cancel`
/// immediately so a cancelled pre-reserved compaction can never ABA-steal a later pass.
fn try_reserve_compaction(
    sess: &mut ManagedSession,
) -> Option<(u64, oneshot::Receiver<CompactionInterrupt>)> {
    if sess.compacting || sess.active_compaction_gen.is_some() {
        return None;
    }
    sess.compacting = true;
    sess.compaction_started = false;
    sess.compaction_interrupted = None;
    // Supersede any lingering detached background waiter so it can never clobber an
    // active compaction pass or pop queued prompts out from under `sess.compacting`.
    sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
    sess.detached_bg_wait_gen = None;
    sess.foreground_yield_tx = None;
    sess.cancel_before_turn_start = false;
    if let Some(tx) = sess.active_turn_cancel.take() {
        let _ = tx.send(TurnInterrupt::Disconnected);
    }
    sess.compaction_gen = sess.compaction_gen.wrapping_add(1);
    let gen = sess.compaction_gen;
    sess.active_compaction_gen = Some(gen);
    let (cancel_tx, cancel_rx) = oneshot::channel();
    sess.active_compaction_cancel = Some(cancel_tx);
    Some((gen, cancel_rx))
}

/// Atomically reserves turn execution under the `sessions` lock so concurrent
/// `prompt.send` / `switch_provider` / `compact` commands arriving while an
/// async `before_prompt` hook awaits a Host RPC see a busy session and queue
/// cleanly instead of racing into duplicate turns.
///
/// Returns `Some(reserved_turn_gen)` to pass explicitly into `run_prompt_turn`.
pub(super) fn try_reserve_turn_status(sess: &mut ManagedSession) -> Option<u64> {
    if sess.compacting
        || matches!(
            sess.state.header.status,
            SessionStatus::Running | SessionStatus::Connecting | SessionStatus::NeedsPermission
        )
    {
        return None;
    }
    sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
    sess.detached_bg_wait_gen = None;
    sess.foreground_yield_tx = None;
    sess.active_turn_cancel = None;
    sess.cancel_before_turn_start = false;
    sess.state.header.status = if sess.live.is_some() {
        SessionStatus::Running
    } else {
        SessionStatus::Connecting
    };
    Some(sess.active_turn_gen)
}

/// Applies `before_prompt` hook rewrites consistently across `item.prompt` and
/// `item.blocks` (mirroring `prompt.queue.control` `"update"` so prompt-only
/// rewrites reach upstream `session/prompt` even when `item.blocks` is non-empty).
fn apply_before_prompt_rewrite(
    item: &mut QueuedPrompt,
    prompt: Option<String>,
    blocks: Option<Vec<ContentBlock>>,
) {
    if let Some(b) = blocks {
        item.blocks = b;
        if let Some(p) = prompt {
            item.prompt = p;
        }
        return;
    }
    if let Some(p) = prompt {
        if !item.blocks.is_empty() {
            if item
                .blocks
                .iter()
                .all(|blk| matches!(blk, ContentBlock::Text { .. }))
            {
                item.blocks = vec![ContentBlock::Text { text: p.clone() }];
            } else if let Some(ContentBlock::Text { text }) = item
                .blocks
                .iter_mut()
                .find(|blk| matches!(blk, ContentBlock::Text { .. }))
            {
                *text = p.clone();
            } else {
                item.blocks
                    .insert(0, ContentBlock::Text { text: p.clone() });
            }
        }
        item.prompt = p;
    }
}
