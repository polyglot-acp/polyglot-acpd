//! Shared turn settlement state machine for foreground, detached-background, and early-interrupt exits (`ADR 0002`, `ADR 0004 v2`, Layer 3).
//!
//! # Callers (upstream)
//! - `crate::runtime::prompt::turn` (`run_prompt_turn`, `spawn_detached_background_waiter`)
//!
//! # Callees (downstream)
//! - `crate::runtime::prompt::reservation` (`try_reserve_compaction`)
//! - `crate::runtime::prompt::guards` (`CompactionGuard`)
//! - `crate::runtime::prompt::config` (`apply_config_map_for_turn`)
//! - `crate::runtime::prompt::compaction` (`CompactionExit`, `execute_session_compaction`, `pop_next_after_compaction`)
//! - `crate::runtime::approval` (`drain_pending_approvals_under_sessions_lock`, `finish_cancelled_approvals`)

use std::collections::BTreeMap;
use std::time::Instant;

use crate::acp::{SessionPromptResult, StopReason};
use crate::hub::{ChildCompletionStatus, ProviderAffinityRecord, SteerPhase, TranscriptDeltaOp};
use crate::now_rfc3339;
use crate::runtime::{AcpdEngine, PendingBoundaryCompaction, QueuedPrompt, TurnInterrupt};

use super::compaction::CompactionExit;
use super::guards::CompactionGuard;
use super::reservation::try_reserve_compaction;

impl AcpdEngine {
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
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn settle_turn_result(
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
            let was_host_turn = sess.state.is_host_maintenance_turn_active();
            let now = now_rfc3339();
            let mut ops = if full_disconnect_settle {
                // Live peer was detached & killed (suppressing `PeerEvent::Closed`) or a detached
                // background wakeup was cancelled; finalize ALL open entries (including killed
                // background daemons) instead of excluding `bg_ids`.
                sess.state.apply_turn_result(&res, &now, duration_ms)
            } else {
                let bg_ids = sess.semantic.background_tool_call_ids().clone();
                sess.state.apply_turn_result_with_options(
                    &res,
                    &now,
                    duration_ms,
                    &bg_ids,
                    yielded_to_background,
                )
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
                let _ = sess
                    .semantic
                    .on_turn_settled_with_yield(res.stop_reason, yielded_to_background);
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
                            && crate::reducer::entry_subagent_id(e).is_none()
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
                    && !was_host_turn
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

    /// Settles an early `UserCancelled` or `ForceSteer` interrupt during Step 2 (`ensure_connected`)
    /// or Step 2.5 (`config_overrides`), atomically draining pending approvals, consuming any
    /// scheduled `pending_compaction` (so it can never strand on `Idle`), executing scheduled
    /// compaction when `ForceSteer` triggered it, and returning the next reserved prompt (if any).
    pub(super) async fn settle_early_turn_interrupt(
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
                    (
                        crate::runtime::DetachedTeardown::empty(),
                        None,
                        None,
                        Vec::new(),
                    )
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
                    (
                        self.track_detached_live(live),
                        steered,
                        scheduled_compaction,
                        drained,
                    )
                }
            } else {
                (
                    crate::runtime::DetachedTeardown::empty(),
                    None,
                    None,
                    Vec::new(),
                )
            }
        };
        if !drained_approvals.is_empty() {
            self.finish_cancelled_approvals(drained_approvals).await;
        }
        live_to_kill.finish().await;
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
}
