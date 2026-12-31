//! Generation-checked RAII panic/abort guards and generation-guarded error/teardown helpers (Layer 1).
//!
//! Strictly enforces the `sessions -> approvals` lock order during abort recovery and prevents
//! stale tasks from clobbering newer turn or compaction generations.
//!
//! # Callers (upstream)
//! - `crate::runtime::prompt::{compaction, settlement, turn}`
//!
//! # Callees (downstream)
//! - `crate::runtime::AcpdEngine` (`drain_pending_approvals_under_sessions_lock`, `finish_cancelled_approvals`, `take_child_completed_event`, `emit_and_deliver_child_completed*`)

use crate::hub::{
    AgentActivityState, ChildCompletedEvent, ChildCompletionStatus, SessionStatus, SteerPhase,
    TranscriptDeltaOp,
};
use crate::now_rfc3339;
use crate::runtime::{AcpdEngine, ManagedSession};

impl AcpdEngine {
    /// Detaches and returns the session's live upstream handle under lock ONLY if
    /// `active_turn_gen == expected_turn_gen`, preventing a late-waking turn from killing a newer
    /// turn's live connection.
    pub(super) async fn detach_live_handle_if_gen(
        &self,
        session_id: &str,
        expected_turn_gen: u64,
    ) -> crate::runtime::DetachedTeardown {
        let mut map = self.inner.sessions.lock().await;
        let Some(sess) = map.get_mut(session_id) else {
            return crate::runtime::DetachedTeardown::empty();
        };
        if sess.active_turn_gen != expected_turn_gen {
            return crate::runtime::DetachedTeardown::empty();
        }
        sess.state.acp_session_id = None;
        self.track_detached_live(sess.detach_live())
    }

    pub(in crate::runtime) async fn mark_session_error_if_gen(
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
        let touch_updated_at = sess.state.should_touch_activity_timestamp();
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
            sess.state.clear_active_turn_meta();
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
        if touch_updated_at {
            sess.state.header.updated_at = Some(now);
        }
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

/// Generation-checked RAII safety guard guaranteeing `sess.compacting` and active compaction
/// state are always released if `execute_session_compaction` panics or is externally aborted.
pub(super) struct CompactionGuard {
    engine: AcpdEngine,
    session_id: String,
    my_gen: u64,
    armed: bool,
}

impl CompactionGuard {
    pub(super) fn new(engine: AcpdEngine, session_id: String, my_gen: u64) -> Self {
        Self {
            engine,
            session_id,
            my_gen,
            armed: true,
        }
    }

    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }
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
                    let drained: Vec<crate::runtime::PendingApprovalEntry> = keys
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
pub(super) struct TurnGuard {
    engine: AcpdEngine,
    session_id: String,
    my_gen: u64,
    armed: bool,
}

impl TurnGuard {
    pub(super) fn new(engine: AcpdEngine, session_id: String, my_gen: u64) -> Self {
        Self {
            engine,
            session_id,
            my_gen,
            armed: true,
        }
    }

    pub(super) fn disarm(&mut self) {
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
                    let drained: Vec<crate::runtime::PendingApprovalEntry> = keys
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
    let touch_updated_at = sess.state.should_touch_activity_timestamp();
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
        if touch_updated_at {
            sess.state.header.updated_at = Some(now);
        }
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
