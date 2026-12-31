//! Tier-1 native mid-turn steering and Tier-2 tool-boundary / hard-interrupt escalation (`ADR 0002`, Layer 5).
//!
//! # Callers (upstream)
//! - `crate::runtime::prompt::dispatch` (`handle_prompt_send` when `PromptDispatchMode::Steer` arrives on a running session)
//!
//! # Callees (downstream)
//! - `crate::runtime::prompt::reservation` (`apply_before_prompt_rewrite`)
//! - `crate::runtime::prompt::turn` (`run_prompt_turn`)
//! - `crate::runtime::prompt::cancel` (`force_settle_cancelled_if_unchanged_inner`)
//! - `crate::runtime::{hook, approval, child_completion}`

use std::collections::BTreeMap;

use serde_json::json;
use tokio::sync::oneshot;

use crate::acp::ContentBlock;
use crate::client::SteerOutcome;
use crate::error::AcpdError;
use crate::hub::{ChildCompletionStatus, SessionStatus, SteerPhase};
use crate::now_rfc3339;
use crate::runtime::hook::BeforePromptHookOutcome;
use crate::runtime::{AcpdEngine, CompactionInterrupt, QueuedPrompt, TurnInterrupt};

use super::reservation::apply_before_prompt_rewrite;

impl AcpdEngine {
    /// Handles a `PromptDispatchMode::Steer` submission against an active session via Tier-1
    /// native steering with seamless fallback to Tier-2 `steer_buffer` and boundary/hard
    /// interrupt escalation (`ADR 0002`).
    pub(super) async fn handle_prompt_steer(
        &self,
        corr_id: String,
        session_id: String,
        cmid: Option<String>,
        force_interrupt: bool,
        mut item: QueuedPrompt,
        has_prompt_content: bool,
    ) {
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
            let Some(sess) = map.get(&session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", session_id),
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
            && !force_interrupt
            && cur_steer_phase == SteerPhase::Idle
            && steer_buf_empty
            && item.config_overrides.is_empty()
            && has_prompt_content;

        if can_try_tier1 {
            if let (Some(client), Some(acp_sid), Some(primary_method)) =
                (client_opt.clone(), acp_sid_opt.clone(), advertised_method)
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
                    Err(_) => Err(AcpdError::Timeout("native steer RPC timed out".to_string())),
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
                        if let Some(sess) = map.get_mut(&session_id) {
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
                        self.emit_ack_extra(corr_id, Some("steered".to_string()), None, extra);
                        return;
                    }
                    Ok(SteerOutcome::PromptRequired) => {
                        // Agent turn finished concurrently before steer landed;
                        // fall through cleanly to start a normal owned turn if idle,
                        // or buffer in Tier-2 if another turn is somehow still active.
                        let reserved_gen = {
                            let mut map = self.inner.sessions.lock().await;
                            self.reserve_turn_for_item_locked(&mut map, &session_id, &item)
                        };
                        if let Some(gen) = reserved_gen {
                            let mut extra = BTreeMap::new();
                            if let Some(id) = cmid {
                                extra.insert("clientMessageId".to_string(), json!(id));
                            }
                            self.emit_ack_extra(corr_id, Some("accepted".to_string()), None, extra);
                            let engine = self.clone();
                            tokio::spawn(async move {
                                engine.run_prompt_turn(session_id, item, gen).await;
                            });
                            return;
                        }
                    }
                    Ok(SteerOutcome::UnsupportedMethod | SteerOutcome::Failed) | Err(_) => {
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
                drained_approvals: Vec<crate::runtime::PendingApprovalEntry>,
            },
            Steer {
                detail: &'static str,
                should_cancel_now: bool,
                client_opt: Option<crate::client::AcpClient>,
                acp_sid_opt: Option<String>,
                turn_cancel_tx: Option<oneshot::Sender<TurnInterrupt>>,
                snap_turn_gen: u64,
                snap_compact_gen: u64,
                drained_approvals: Vec<crate::runtime::PendingApprovalEntry>,
            },
        }
        let tier2_action = {
            let mut map = self.inner.sessions.lock().await;
            let mut reserved_fx = None;
            let mut cancelled_compact_child = None;
            let action = match map.get_mut(&session_id) {
                None => Tier2SteerAction::NotFound,
                Some(sess) if sess.compacting => {
                    // Compaction started while `before_prompt` hook or Tier-1 steer
                    // was in flight: preserve the invariant that only explicit
                    // `force_interrupt` cancels active compaction; normal steers
                    // queue FIFO to run cleanly after compaction settles.
                    if force_interrupt {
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
                                cancelled_compact_child = self.take_child_completed_event(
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
                                } else if let Some(buffered) = sess.steer_buffer.pop_front() {
                                    sess.steer_phase = SteerPhase::Idle;
                                    let ops = vec![sess.steer_state_update_op()];
                                    match self.reserve_turn_on_session(sess, &buffered) {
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
                                    if !sess.queued_prompts.is_empty() && !sess.is_queue_paused {
                                        sess.is_queue_paused = true;
                                        sess.queue_pause_reason = Some("cancelled".to_string());
                                        ops.push(sess.queue_replace_op());
                                    }
                                    if !ops.is_empty() {
                                        self.push_ops_and_maybe_flush(sess, ops);
                                    }
                                    Tier2SteerAction::CompactionCancelled
                                }
                            } else {
                                sess.compaction_interrupted = Some(CompactionInterrupt::ForceSteer);
                                if has_prompt_content {
                                    sess.steer_buffer.push_back(item.clone());
                                }
                                sess.steer_phase = SteerPhase::Cancelling;
                                let mut ops = vec![sess.steer_state_update_op()];
                                let drained_approvals = self
                                    .drain_approvals_for_interrupt_under_sessions_lock(
                                        &session_id,
                                        sess,
                                        &mut ops,
                                    )
                                    .await;
                                self.push_ops_and_maybe_flush(sess, ops);
                                Tier2SteerAction::InterruptCompaction {
                                    client_opt: sess.live.as_ref().map(|l| l.client.clone()),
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
                        sess.state.header.queued_prompt_count = sess.queued_prompts.len() as u32;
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
                        if let Some((gen, fx)) = self.reserve_turn_on_session(sess, &item) {
                            // Turn settled while attachments or Tier-1 steer ran: dispatch
                            // immediately instead of stranding in `steer_buffer`.
                            reserved_fx = Some(fx);
                            Tier2SteerAction::DispatchNow(gen)
                        } else {
                            let escalate = force_interrupt
                                || sess.steer_phase == SteerPhase::AwaitingToolBoundary;
                            if sess
                                .pending_compaction
                                .as_ref()
                                .is_some_and(|p| p.trigger == crate::acp::CompactionTrigger::Auto)
                            {
                                sess.pending_compaction = None;
                            }
                            sess.steer_buffer.push_back(item.clone());
                            let has_fg_tools = sess.semantic.has_active_foreground_tools();
                            let (next_phase, detail, cancel_now) = if !has_fg_tools || escalate {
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
                                        &session_id,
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
                    } else {
                        let escalate =
                            force_interrupt || sess.steer_phase == SteerPhase::AwaitingToolBoundary;
                        // Explicit user steering preempts any unattended auto-compaction
                        // pending for the next tool boundary.
                        if sess
                            .pending_compaction
                            .as_ref()
                            .is_some_and(|p| p.trigger == crate::acp::CompactionTrigger::Auto)
                        {
                            sess.pending_compaction = None;
                        }
                        let has_fg_tools = sess.semantic.has_active_foreground_tools();
                        let (next_phase, detail, cancel_now) = if !has_fg_tools || escalate {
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
                                    &session_id,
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
                self.apply_reserved_turn_effects_locked(&mut map, &session_id, fx);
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
                    format!("session \"{}\" not found", session_id),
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
                self.emit_ack_extra(corr_id, Some("steer_cancelling".to_string()), None, extra);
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
                    let _ = tokio::time::timeout(cancel_grace, client.cancel(&acp_sid)).await;
                }
                let delivered = compact_cancel_tx
                    .is_some_and(|tx| tx.send(CompactionInterrupt::ForceSteer).is_ok());
                if !delivered {
                    let engine = self.clone();
                    let sid = session_id.clone();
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
                self.emit_ack_extra(corr_id, Some("steer_cancelling".to_string()), None, extra);
                return;
            }
            Tier2SteerAction::DispatchNow(reserved_gen) => {
                let mut extra = BTreeMap::new();
                if let Some(id) = cmid {
                    extra.insert("clientMessageId".to_string(), json!(id));
                }
                self.emit_ack_extra(corr_id, Some("accepted".to_string()), None, extra);
                let engine = self.clone();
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
            if let (Some(client), Some(acp_sid)) = (fresh_client_opt, fresh_acp_sid_opt) {
                let _ = tokio::time::timeout(cancel_grace, client.cancel(&acp_sid)).await;
            }
            let delivered =
                turn_cancel_tx.is_some_and(|tx| tx.send(TurnInterrupt::ForceSteer).is_ok());
            if !delivered {
                // No active turn waiter received the interrupt (e.g. orphaned
                // `Running` session or mid-hook wait); arm a bounded fallback
                // watchdog that force-settles and dispatches the steered prompt.
                let engine = self.clone();
                let sid = session_id.clone();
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
    }
}
