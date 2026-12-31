//! Session-exclusive context compaction execution and settlement (`ADR 0004`, Layer 2).
//!
//! Strictly stays at Layer 2 with zero reverse imports to `settlement`, `turn`, `cancel`,
//! `steer`, `delegation`, or `dispatch`. Inbound `session.compact` routing lives in Layer 6
//! (`dispatch.rs`).
//!
//! # Callers (upstream)
//! - `crate::runtime::prompt::settlement` (`settle_turn_result`, `settle_early_turn_interrupt`)
//! - `crate::runtime::prompt::turn` (`spawn_detached_background_waiter`, `run_prompt_turn`)
//! - `crate::runtime::prompt::dispatch` (`handle_session_compact`)
//!
//! # Callees (downstream)
//! - `crate::runtime::prompt::reservation` (`try_reserve_compaction`)
//! - `crate::runtime::prompt::guards` (`CompactionGuard`, `TurnGuard`)
//! - `crate::runtime::connection` (`ensure_connected`, `ConnectOwner::Compaction`)
//! - `crate::runtime::child_completion` (`reserve_turn_on_session`, `take_child_completed_event`, `emit_and_deliver_child_completed_locked`)

use tokio::sync::oneshot;

use crate::acp::{ContentBlock, StopReason};
use crate::error::AcpdError;
use crate::hub::{
    AgentActivityState, ChildCompletionStatus, SessionStatus, SteerPhase, TranscriptDeltaOp,
};
use crate::now_rfc3339;
use crate::runtime::connection::ConnectOwner;
use crate::runtime::{
    AcpdEngine, CompactionInterrupt, DetachedTeardown, PendingApprovalEntry, QueuedPrompt,
};

use super::guards::{CompactionGuard, TurnGuard};
use super::reservation::try_reserve_compaction;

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

enum CompactionOutcome {
    Completed(Option<String>),
    Cancelled,
    Failed(AcpdError),
    AlreadySettledExternally,
}

impl AcpdEngine {
    /// Pops the highest-priority prompt queued or force-steered while a compaction pass ran,
    /// atomically reserving its turn generation.
    pub(super) async fn pop_next_after_compaction(
        &self,
        session_id: &str,
    ) -> Option<(QueuedPrompt, u64)> {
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

    #[allow(clippy::too_many_arguments)]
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
        let mut live_to_kill = DetachedTeardown::empty();
        let mut drained_approvals: Vec<PendingApprovalEntry> = Vec::new();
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
                    live_to_kill = self.track_detached_live(sess.detach_live());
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
        live_to_kill.finish().await;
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
}
