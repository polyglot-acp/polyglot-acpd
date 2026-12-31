//! Mainline prompt turn execution loop and detached background waiter (`ADR 0002`, `ADR 0003`, Layer 4).
//!
//! # Callers (upstream)
//! - `crate::runtime::prompt::{dispatch, steer, cancel, delegation}`
//! - `crate::runtime::child_completion` (opt-in parent auto-wakeup turns; pre-existing cross-module method cycle)
//!
//! # Callees (downstream)
//! - `crate::runtime::prompt::reservation` (`try_reserve_compaction`, `apply_before_prompt_rewrite`)
//! - `crate::runtime::prompt::guards` (`TurnGuard`, `CompactionGuard`, `detach_live_handle_if_gen`, `mark_session_error_if_gen`)
//! - `crate::runtime::prompt::config` (`apply_config_map_for_turn`)
//! - `crate::runtime::prompt::compaction` (`CompactionExit`, `execute_session_compaction`, `pop_next_after_compaction`)
//! - `crate::runtime::prompt::settlement` (`settle_turn_result`, `settle_early_turn_interrupt`)
//! - `crate::runtime::{connection, hook, approval, child_completion}`

use std::collections::BTreeMap;
use std::time::Instant;

use tokio::sync::oneshot;

use crate::acp::{ContentBlock, SessionPromptResult, StopReason};
use crate::error::AcpdError;
use crate::hub::{
    AgentActivityState, ChildCompletedEvent, ChildCompletionStatus, SessionStatus, SteerPhase,
    TranscriptDeltaOp, TranscriptEntry,
};
use crate::now_rfc3339;
use crate::runtime::connection::ConnectOwner;
use crate::runtime::hook::BeforePromptHookOutcome;
use crate::runtime::{AcpdEngine, QueuedPrompt, TurnInterrupt};

use super::compaction::CompactionExit;
use super::guards::{CompactionGuard, TurnGuard};
use super::reservation::{apply_before_prompt_rewrite, try_reserve_compaction};

impl AcpdEngine {
    /// Executes a reserved mainline prompt turn (and any chained steer/compaction/FIFO
    /// continuations) with `TurnGuard` panic/abort protection, `before_prompt` hook
    /// evaluation, 3-tier cold resume, and detached background-waiter handoff.
    pub(in crate::runtime) fn run_prompt_turn(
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
                                    if item.turn_meta.as_ref().map_or(
                                        true,
                                        crate::hub::HostTurnMeta::should_touch_activity_timestamp,
                                    ) {
                                        sess.state.header.updated_at = Some(now);
                                    }
                                    sess.state.clear_active_turn_meta();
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
                        let prev_updated_at = sess.state.header.updated_at.clone();
                        let mut ops = sess.state.apply_turn_result(&cancel_res, &now, None);
                        if !item.turn_meta.as_ref().map_or(
                            true,
                            crate::hub::HostTurnMeta::should_touch_activity_timestamp,
                        ) {
                            sess.state.header.updated_at = prev_updated_at;
                        }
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
                        sess.state.clear_active_turn_meta();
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
                        sess.state.touch_updated_at_if_allowed(&now_rfc3339());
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
                        let ops = sess.state.apply_user_prompt_with_turn_meta(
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
                            item.turn_meta,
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
                    Preempted(Box<QueuedPrompt>, u64, Option<Box<ChildCompletedEvent>>),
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
                            sess.state.clear_active_turn_meta();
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
                                    PreConnectCheck::Preempted(
                                        Box::new(s),
                                        next_gen,
                                        preempted_ev.map(Box::new),
                                    )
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
                            self.emit_and_deliver_child_completed(*ev).await;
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
                        if let Some((handle, bg_cancel_rx)) = detached_task {
                            self.spawn_detached_background_waiter(
                                session_id.clone(),
                                my_gen,
                                handle,
                                bg_cancel_rx,
                            );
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

    /// Spawns the detached background-waiter task after foreground yield settlement completes,
    /// ensuring proactive background-timer completions, `prompt.cancel` / `force_steer`
    /// interrupts, and RPC failures settle through the generation-guarded state machine
    /// without racing foreground yield settlement.
    fn spawn_detached_background_waiter(
        &self,
        session_id: String,
        my_gen: u64,
        mut handle: tokio::task::JoinHandle<crate::error::Result<SessionPromptResult>>,
        mut bg_cancel_rx: oneshot::Receiver<TurnInterrupt>,
    ) {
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
                            sess.state.clear_active_turn_meta();
                        }
                    }
                }
                DetachedWaitOutcome::Failed(err_msg) => {
                    let (should_mark_error, drained_approvals, child_completed) = {
                        let mut map = engine_bg.inner.sessions.lock().await;
                        if let Some(sess) = map.get_mut(&sid_bg) {
                            if sess.active_turn_gen == my_gen && !sess.compacting {
                                sess.detached_bg_wait_gen = None;
                                sess.active_turn_cancel = None;
                                sess.pending_compaction = None;
                                sess.state.header.has_pending_permission = false;
                                sess.state.header.has_pending_question = false;
                                let drained = engine_bg
                                    .drain_pending_approvals_under_sessions_lock(&sid_bg)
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
                                    sess.state.clear_active_turn_meta();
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
                            .mark_session_error_if_gen(&sid_bg, Some(my_gen), err_msg)
                            .await;
                    } else if let Some(ev) = child_completed {
                        engine_bg.emit_and_deliver_child_completed(ev).await;
                    }
                }
                DetachedWaitOutcome::ForceCancelled { force_steer } => {
                    let (live_to_kill, next_after_wakeup, scheduled_compaction, drained_approvals) = {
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
                        let mut ops = sess.state.apply_turn_result(&cancel_res, &now, None);
                        if sess.state.usage.live_tps.take().is_some() {
                            ops.push(TranscriptDeltaOp::UsageUpdate {
                                usage: sess.state.usage.clone(),
                            });
                        }
                        let _ = sess.semantic.on_agent_disconnected();
                        if sess.semantic.take_background_dirty() {
                            ops.push(sess.background_tasks_replace_op());
                        }
                        let mut popped = if force_steer && !sess.steer_buffer.is_empty() {
                            let steered = sess.steer_buffer.pop_front();
                            sess.steer_phase = SteerPhase::Idle;
                            ops.push(sess.steer_state_update_op());
                            steered
                        } else {
                            if sess.steer_phase != SteerPhase::Idle || !sess.steer_buffer.is_empty()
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
                                    && (pc.trigger != crate::acp::CompactionTrigger::Auto
                                        || !sess.auto_compact_halted)
                                    && (popped.is_none()
                                        || pc.trigger == crate::acp::CompactionTrigger::Manual)
                                {
                                    if let Some(steered) = popped.take() {
                                        sess.steer_buffer.push_front(steered);
                                        ops.push(sess.steer_state_update_op());
                                    }
                                    try_reserve_compaction(sess).map(|reservation| {
                                        if pc.trigger == crate::acp::CompactionTrigger::Auto {
                                            sess.last_auto_compacted_context_used =
                                                Some(sess.state.usage.context_used);
                                        }
                                        (pc, reservation)
                                    })
                                } else {
                                    None
                                }
                            })
                        } else {
                            None
                        };
                        let defer_child_completion_for_auto_continue = scheduled_compaction
                            .as_ref()
                            .is_some_and(|(pc, _)| pc.auto_continue);
                        let child_completed = if defer_child_completion_for_auto_continue {
                            None
                        } else {
                            engine_bg.take_child_completed_event(
                                sess,
                                ChildCompletionStatus::Cancelled,
                                Some("Turn cancelled."),
                                &now,
                            )
                        };
                        let (popped_reserved, popped_fx) = if let Some(item_p) = popped.take() {
                            match engine_bg.reserve_turn_on_session(sess, &item_p) {
                                Some((next_gen, fx)) => (Some((item_p, next_gen)), Some(fx)),
                                None => {
                                    sess.steer_buffer.push_front(item_p);
                                    ops.push(sess.steer_state_update_op());
                                    if scheduled_compaction.is_none() {
                                        sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
                                    }
                                    (None, None)
                                }
                            }
                        } else {
                            if scheduled_compaction.is_none() {
                                sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
                            }
                            (None, None)
                        };
                        engine_bg.emit_ops_immediately(&sid_bg, sess, ops);
                        if let Some(ev) = child_completed {
                            engine_bg.emit_and_deliver_child_completed_locked(&mut map, ev);
                        }
                        if let Some(fx) = popped_fx {
                            engine_bg.apply_reserved_turn_effects_locked(&mut map, &sid_bg, fx);
                        }
                        let drained = engine_bg
                            .drain_pending_approvals_under_sessions_lock(&sid_bg)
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
                            CompactionGuard::new(engine_bg.clone(), sid_bg.clone(), *gen)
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
                                    next_after = engine_bg.pop_next_after_compaction(&sid_bg).await;
                                }
                            }
                            CompactionExit::Stop => {}
                        }
                    }
                    if let Some((next_item, next_gen)) = next_after {
                        engine_bg.run_prompt_turn(sid_bg, next_item, next_gen).await;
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
                            .run_prompt_turn(sid_bg, next_after_wakeup, next_gen)
                            .await;
                    }
                }
            }
        });
    }
}
