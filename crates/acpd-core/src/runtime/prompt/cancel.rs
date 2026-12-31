//! Prompt cancellation and universal cancel safety watchdog settlement (Layer 5).
//!
//! # Callers (upstream)
//! - `crate::runtime::AcpdEngine::handle_envelope` (`prompt.cancel`)
//! - `crate::runtime::child_completion` (`cancel_session_turn_inner` with `include_detached_waiter = true`)
//! - `crate::runtime::prompt::{steer, dispatch}` (`force_settle_cancelled_if_unchanged*`)
//!
//! # Callees (downstream)
//! - `crate::runtime::prompt::turn` (`run_prompt_turn`)
//! - `crate::runtime::{approval, hook, child_completion}`

use crate::acp::{SessionPromptResult, StopReason};
use crate::hub::{
    ChildCompletionStatus, PromptCancelRequest, SessionStatus, SteerPhase, TranscriptDeltaOp,
};
use crate::now_rfc3339;
use crate::runtime::{AcpdEngine, CompactionInterrupt, TurnInterrupt};

impl AcpdEngine {
    /// Handles inbound `prompt.cancel` by signalling active turn/compaction cancellation.
    pub(in crate::runtime) async fn handle_prompt_cancel(
        &self,
        corr_id: String,
        req: PromptCancelRequest,
    ) {
        self.cancel_session_turn_inner(&req.session_id, false).await;
        self.emit_ack(corr_id, Some("cancel_sent".to_string()), None);
    }

    /// Cancels an actively running foreground turn or compaction pass for `session_id`.
    /// When `include_detached_waiter == false` (normal `prompt.cancel`), an already-`Idle`
    /// foreground session with detached background tasks is left untouched (`TD-002a`).
    /// When `include_detached_waiter == true` (explicit `session.background_task.cancel` of a
    /// local child session), an active `detached_bg_wait_gen` waiter is also cancelled so the
    /// child stops cleanly and emits `orchestration.child_completed(cancelled)`.
    pub(in crate::runtime) async fn cancel_session_turn_inner(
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
                    sess.state.clear_active_turn_meta();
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
    pub(in crate::runtime) async fn force_settle_cancelled_if_unchanged(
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

    pub(super) async fn force_settle_cancelled_if_unchanged_inner(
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
}
