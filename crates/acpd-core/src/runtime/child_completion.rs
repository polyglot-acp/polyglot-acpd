//! Detached background task cancellation and asynchronous `orchestration.child_completed`
//! emission/delivery (`TD-002a`).
//!
//! Strictly separate from synchronous ADR 0008 `host.hook.invoke` gates:
//! - `orchestration.child_completed` is ALWAYS emitted onto the outbound event bus so the
//!   Relay Hub and connected clients update fleet/child UI immediately with zero polling.
//! - Parent LLM auto-wakeup is strictly opt-in (`notifyParentOnComplete == true`), respects
//!   E-Stop / paused queues (`is_queue_paused`) and FIFO ordering, and carries an anti-loop
//!   guard (`is_child_completion_notification`) preventing wakeup turns from re-emitting.

use std::collections::{BTreeMap, HashMap, VecDeque};

use serde_json::json;
use uuid::Uuid;

use crate::hub::{
    BackgroundTaskKind, BackgroundTaskRecord, BackgroundTaskStatus, ChildCompletedEvent,
    ChildCompletionStatus, Envelope, OrchestrationWakeupControlAction,
    OrchestrationWakeupControlRequest, SessionBackgroundTaskCancelRequest, SessionStatus,
    SteerPhase, TranscriptDeltaOp, TranscriptEntry,
};

use super::prompt::try_reserve_turn_status;
use super::{
    new_msg_id, now_rfc3339, AcpdEngine, ActiveChildParentTarget, CompactionInterrupt,
    ManagedSession, QueuedPrompt,
};

/// Memory bound for per-session tracked `dispatchId` entries (`PLG-44`).
/// Sized so a long-lived orchestrator session retains recent dedup state without unbounded growth.
const MAX_TRACKED_WAKEUP_DISPATCHES: usize = 256;

/// Memory bound for per-session `(childNodeId, childSessionId)` observed-turn watermarks (`PLG-44`).
const MAX_TRACKED_CHILD_WATERMARKS: usize = 128;

#[derive(Debug, Clone)]
enum DispatchWakeupState {
    /// A synchronous `waitForTurn=true` call is still awaiting its direct reply; any racing
    /// asynchronous `orchestration.child_completed` is parked here instead of double-waking.
    SyncWaiting {
        parked: Option<Box<ChildCompletedEvent>>,
    },
    /// Asynchronous wakeup is eligible to fire once (either `waitForTurn=false` or sync timed out).
    AsyncHandover,
    /// This `dispatchId` has already been delivered (sync or async); all later copies are dropped.
    Consumed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WakeupGateDecision {
    Deliver,
    Park,
    Suppress,
}

/// Caller-side First-Wins `dispatchId` + monotonic `(mainline_epoch, child_turn_index)` watermark dedup gate (`PLG-44`).
///
/// Stored per parent [`ManagedSession`] so eviction/deletion frees all dedup memory automatically.
#[derive(Debug, Default)]
pub(crate) struct ParentWakeupGate {
    dispatches: HashMap<String, DispatchWakeupState>,
    dispatch_order: VecDeque<String>,
    max_observed_turn: HashMap<(String, String), (u64, u32)>,
    watermark_order: VecDeque<(String, String)>,
}

impl ParentWakeupGate {
    fn insert_dispatch(&mut self, dispatch_id: String, state: DispatchWakeupState) {
        if !self.dispatches.contains_key(&dispatch_id) {
            self.dispatch_order.push_back(dispatch_id.clone());
        }
        self.dispatches.insert(dispatch_id, state);
        while self.dispatches.len() > MAX_TRACKED_WAKEUP_DISPATCHES {
            if let Some(oldest) = self.dispatch_order.pop_front() {
                self.dispatches.remove(&oldest);
            } else {
                break;
            }
        }
    }

    pub(super) fn register_dispatch(&mut self, dispatch_id: &str, wait_for_turn: bool) {
        let trimmed = dispatch_id.trim();
        if trimmed.is_empty() || self.dispatches.contains_key(trimmed) {
            return;
        }
        let state = if wait_for_turn {
            DispatchWakeupState::SyncWaiting { parked: None }
        } else {
            DispatchWakeupState::AsyncHandover
        };
        self.insert_dispatch(trimmed.to_string(), state);
    }

    pub(super) fn record_observation(
        &mut self,
        child_node_id: &str,
        child_session_id: &str,
        observed_mainline_epoch: u64,
        observed_turn_index: u32,
    ) {
        let child_sid = child_session_id.trim();
        if child_sid.is_empty() || observed_turn_index == 0 {
            return;
        }
        let key = (child_node_id.trim().to_string(), child_sid.to_string());
        let candidate = (observed_mainline_epoch, observed_turn_index);
        if let Some(existing) = self.max_observed_turn.get_mut(&key) {
            if candidate > *existing {
                *existing = candidate;
            }
            return;
        }
        self.watermark_order.push_back(key.clone());
        self.max_observed_turn.insert(key, candidate);
        while self.max_observed_turn.len() > MAX_TRACKED_CHILD_WATERMARKS {
            if let Some(oldest) = self.watermark_order.pop_front() {
                self.max_observed_turn.remove(&oldest);
            } else {
                break;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn complete_sync(
        &mut self,
        dispatch_id: &str,
        completed: bool,
        local_node_id: &str,
        child_node_id: Option<&str>,
        child_session_id: Option<&str>,
        observed_mainline_epoch: Option<u64>,
        observed_turn_index: Option<u32>,
    ) -> Option<ChildCompletedEvent> {
        let trimmed = dispatch_id.trim();
        if trimmed.is_empty() {
            return None;
        }
        if completed {
            let (parked_source_node, parked_epoch) = match self.dispatches.get(trimmed) {
                Some(DispatchWakeupState::SyncWaiting { parked: Some(ev) }) => {
                    let src = ev.source_node_id.trim();
                    (
                        (!src.is_empty()).then(|| src.to_string()),
                        ev.child_mainline_epoch,
                    )
                }
                _ => (None, None),
            };
            self.insert_dispatch(trimmed.to_string(), DispatchWakeupState::Consumed);
            if let (Some(child_sid), Some(turn_idx)) = (child_session_id, observed_turn_index) {
                let watermark_node = child_node_id
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .or(parked_source_node.as_deref())
                    .unwrap_or_else(|| local_node_id.trim());
                let epoch = observed_mainline_epoch.or(parked_epoch).unwrap_or(0);
                self.record_observation(watermark_node, child_sid, epoch, turn_idx);
            }
            return None;
        }
        let parked = match self.dispatches.get_mut(trimmed) {
            Some(DispatchWakeupState::SyncWaiting { parked }) => {
                let taken = parked.take();
                self.dispatches
                    .insert(trimmed.to_string(), DispatchWakeupState::AsyncHandover);
                taken
            }
            Some(DispatchWakeupState::Consumed) => return None,
            Some(DispatchWakeupState::AsyncHandover) | None => {
                self.insert_dispatch(trimmed.to_string(), DispatchWakeupState::AsyncHandover);
                return None;
            }
        };
        if let Some(ev) = parked {
            if self.evaluate_incoming(&ev, local_node_id) == WakeupGateDecision::Deliver {
                return Some(*ev);
            }
        }
        None
    }

    pub(super) fn evaluate_incoming(
        &mut self,
        ev: &ChildCompletedEvent,
        local_node_id: &str,
    ) -> WakeupGateDecision {
        let dispatch_id = ev
            .dispatch_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let Some(did) = dispatch_id {
            match self.dispatches.get_mut(did) {
                Some(DispatchWakeupState::SyncWaiting { parked }) => {
                    *parked = Some(Box::new(ev.clone()));
                    return WakeupGateDecision::Park;
                }
                Some(DispatchWakeupState::Consumed) => {
                    return WakeupGateDecision::Suppress;
                }
                Some(DispatchWakeupState::AsyncHandover) | None => {}
            }
        }

        let effective_node = {
            let trimmed = ev.source_node_id.trim();
            if trimmed.is_empty() {
                local_node_id.trim()
            } else {
                trimmed
            }
        };
        let ev_epoch = ev.child_mainline_epoch.unwrap_or(0);
        if let Some(turn_idx) = ev.child_turn_index.filter(|&t| t > 0) {
            let key = (
                effective_node.to_string(),
                ev.child_session_id.trim().to_string(),
            );
            if self
                .max_observed_turn
                .get(&key)
                .is_some_and(|&seen| (ev_epoch, turn_idx) <= seen)
            {
                if let Some(did) = dispatch_id {
                    self.insert_dispatch(did.to_string(), DispatchWakeupState::Consumed);
                }
                return WakeupGateDecision::Suppress;
            }
        }

        if let Some(did) = dispatch_id {
            self.insert_dispatch(did.to_string(), DispatchWakeupState::Consumed);
        }
        if let Some(turn_idx) = ev.child_turn_index.filter(|&t| t > 0) {
            self.record_observation(effective_node, &ev.child_session_id, ev_epoch, turn_idx);
        }
        WakeupGateDecision::Deliver
    }
}

/// Counts active mainline non-host `UserPrompt` turns in `sess` for monotonic watermark stamping (`PLG-44`).
pub(super) fn active_mainline_turn_count(sess: &ManagedSession) -> u32 {
    sess.state
        .entries
        .iter()
        .filter(|entry| {
            matches!(
                entry,
                TranscriptEntry::UserPrompt {
                    detached: false,
                    branch_id: None,
                    turn_meta,
                    ..
                } if !turn_meta
                    .as_ref()
                    .is_some_and(crate::hub::HostTurnMeta::is_host)
            )
        })
        .count() as u32
}

/// Deferred parent-side effects captured atomically when reserving a turn on a session,
/// applied under the same `sessions` lock once the mutable borrow on the child session ends.
pub(super) struct ReservedTurnParentEffects {
    child_title: String,
    target: Option<ActiveChildParentTarget>,
    superseded_ev: Option<ChildCompletedEvent>,
    now: String,
    skip_bg_registration: bool,
    preserve_existing_running_bg: bool,
}

impl AcpdEngine {
    /// Pushes `ops` and flushes any pending coalesced delta immediately for `session_id`.
    pub(super) fn emit_ops_immediately(
        &self,
        session_id: &str,
        sess: &mut ManagedSession,
        ops: Vec<TranscriptDeltaOp>,
    ) {
        if ops.is_empty() {
            return;
        }
        self.push_ops_and_maybe_flush(sess, ops);
        if let Some(batch) = sess.coalescer.flush(session_id, sess.state.next_seq()) {
            sess.delta_ring.push(batch.clone());
            self.emit_delta(batch);
        }
    }

    /// Atomically takes `sess.active_turn_parent_target` (if any) and constructs a bounded,
    /// schema-valid [`ChildCompletedEvent`] stamped with this engine's `node_id` and configured
    /// summary budget (`TD-002a`).
    pub(super) fn take_child_completed_event(
        &self,
        sess: &mut ManagedSession,
        status: ChildCompletionStatus,
        override_summary: Option<&str>,
        completed_at: &str,
    ) -> Option<ChildCompletedEvent> {
        let target = sess.active_turn_parent_target.take()?;
        Some(build_child_completed_event(
            sess,
            target,
            status,
            override_summary,
            completed_at,
            self.inner
                .config
                .runtime
                .limits
                .max_child_completion_summary_chars,
            self.node_id(),
        ))
    }

    /// Installs the active parent target for a starting foreground turn, settling any
    /// unsettled target from a superseded soft-yielded turn cleanly (`TD-002a`).
    pub(super) fn install_turn_parent_target(
        &self,
        sess: &mut ManagedSession,
        item: &QueuedPrompt,
        now: &str,
    ) -> (Option<ActiveChildParentTarget>, Option<ChildCompletedEvent>) {
        install_turn_parent_target_with_limits(
            sess,
            item,
            now,
            self.inner
                .config
                .runtime
                .limits
                .max_child_completion_summary_chars,
            self.node_id(),
        )
    }

    /// Atomically reserves turn status on `sess` and installs its `active_turn_parent_target`
    /// in the same critical section (`TD-002a` R1), returning any parent-side effects to apply
    /// before releasing the `sessions` lock.
    pub(super) fn reserve_turn_on_session(
        &self,
        sess: &mut ManagedSession,
        item: &QueuedPrompt,
    ) -> Option<(u64, ReservedTurnParentEffects)> {
        let is_host_turn = item
            .turn_meta
            .as_ref()
            .is_some_and(crate::hub::HostTurnMeta::is_host);
        if is_host_turn && sess.detached_bg_wait_gen.is_some() {
            // ADR 0019 §2.4: Host maintenance turns never preempt soft-yielded user turns.
            return None;
        }
        let reserved_gen = try_reserve_turn_status(sess)?;
        sess.state
            .set_active_turn_meta(item.turn_meta.as_ref().map(|m| m.sanitize_bounds()));
        let now = now_rfc3339();
        let (target, superseded_ev) = self.install_turn_parent_target(sess, item, &now);
        Some((
            reserved_gen,
            ReservedTurnParentEffects {
                child_title: sess.state.header.title.clone(),
                target,
                superseded_ev,
                now,
                skip_bg_registration: item.is_compaction_auto_continue,
                preserve_existing_running_bg: item.is_child_completion_notification,
            },
        ))
    }

    /// Applies parent-side effects captured by [`Self::reserve_turn_on_session`] under the
    /// already-held `sessions` lock: settles any superseded soft-yielded parent target first,
    /// then registers the new local parent's running subagent `backgroundTasks` entry.
    pub(super) fn apply_reserved_turn_effects_locked(
        &self,
        map: &mut HashMap<String, ManagedSession>,
        session_id: &str,
        effects: ReservedTurnParentEffects,
    ) {
        if let Some(ev) = effects.superseded_ev {
            self.emit_and_deliver_child_completed_locked(map, ev);
        }
        let Some(target) = effects.target else {
            return;
        };
        if !self.is_local_parent_node(target.parent_node_id.as_deref())
            || target.parent_session_id == session_id
        {
            return;
        }
        let Some(parent) = map.get_mut(&target.parent_session_id) else {
            return;
        };
        if effects.skip_bg_registration {
            // Turn 1 already registered `session_id` on `parent` and mid-turn compaction
            // never removes it; a silent auto-continue must never resurrect a task the
            // parent explicitly cancelled or disconnected.
            return;
        }
        if effects.preserve_existing_running_bg
            && parent
                .semantic
                .background_tasks_snapshot()
                .iter()
                .any(|t| t.id == session_id)
        {
            return;
        }
        let title = if effects.child_title.trim().is_empty() {
            format!("Child session {session_id}")
        } else {
            effects.child_title
        };
        parent
            .semantic
            .upsert_background_task(BackgroundTaskRecord {
                id: session_id.to_string(),
                tool_call_id: None,
                title,
                kind: BackgroundTaskKind::Subagent,
                status: BackgroundTaskStatus::Running,
                started_at: Some(effects.now),
                detail: None,
            });
        if parent.semantic.take_background_dirty() {
            let op = parent.background_tasks_replace_op();
            self.emit_ops_immediately(&target.parent_session_id, parent, vec![op]);
        }
    }

    /// One-step reservation helper for callers that hold `sessions` lock and do not need to
    /// retain a mutable borrow on the child session across reservation (`TD-002a` R1).
    pub(super) fn reserve_turn_for_item_locked(
        &self,
        map: &mut HashMap<String, ManagedSession>,
        session_id: &str,
        item: &QueuedPrompt,
    ) -> Option<u64> {
        let (reserved_gen, effects) = {
            let sess = map.get_mut(session_id)?;
            self.reserve_turn_on_session(sess, item)?
        };
        self.apply_reserved_turn_effects_locked(map, session_id, effects);
        Some(reserved_gen)
    }

    /// Returns true if `parent_node_id` targets this engine's node (or is unspecified).
    pub(super) fn is_local_parent_node(&self, parent_node_id: Option<&str>) -> bool {
        parent_node_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map_or(true, |nid| nid == self.node_id())
    }

    /// Cancels a single detached background task (or tracked local child session) without
    /// interrupting or tearing down the parent session's foreground turn or connection (`TD-002a`).
    pub(super) async fn handle_session_background_task_cancel(
        &self,
        corr_id: String,
        req: SessionBackgroundTaskCancelRequest,
    ) {
        let task_id = req.task_id.trim().to_string();
        if task_id.is_empty() {
            self.emit_error(
                corr_id,
                "invalid_payload",
                "taskId must not be empty".to_string(),
            );
            return;
        }
        let cancel_local_child = {
            let mut map = self.inner.sessions.lock().await;
            if !map.contains_key(&req.session_id) {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            }
            let is_local_child = map.get(&task_id).is_some_and(|child| {
                let is_owned_child = child.state.header.parent_session_id.as_deref()
                    == Some(req.session_id.as_str())
                    || child.active_turn_parent_target.as_ref().is_some_and(|t| {
                        t.parent_session_id == req.session_id
                            && self.is_local_parent_node(t.parent_node_id.as_deref())
                    });
                let is_active = child.compacting
                    || child.detached_bg_wait_gen.is_some()
                    || matches!(
                        child.state.header.status,
                        SessionStatus::Running
                            | SessionStatus::Connecting
                            | SessionStatus::NeedsPermission
                    );
                is_owned_child && is_active
            });
            let sess = map.get_mut(&req.session_id).expect("checked above");
            let stopped_task = sess.semantic.cancel_background_task(&task_id);
            if stopped_task.is_none() && !is_local_child {
                self.emit_error(
                    corr_id,
                    "not_found",
                    format!(
                        "background task \"{task_id}\" is not running in session \"{}\"",
                        req.session_id
                    ),
                );
                return;
            }
            let mut ops = Vec::new();
            if let Some(ref stopped) = stopped_task {
                if let Some(ref tcid) = stopped.tool_call_id {
                    for entry in sess.state.entries.iter_mut().rev() {
                        if let TranscriptEntry::ToolCall {
                            id,
                            tool_call_id,
                            status,
                            branch_id,
                            detached,
                            ..
                        } = entry
                        {
                            if !*detached
                                && branch_id.is_none()
                                && tool_call_id == tcid
                                && matches!(
                                    status,
                                    crate::acp::ToolCallStatus::Pending
                                        | crate::acp::ToolCallStatus::InProgress
                                )
                            {
                                *status = crate::acp::ToolCallStatus::Failed;
                                ops.push(TranscriptDeltaOp::ToolCallPatch {
                                    entry_id: id.clone(),
                                    tool_call_id: tool_call_id.clone(),
                                    title: None,
                                    kind: None,
                                    status: Some(crate::acp::ToolCallStatus::Failed),
                                    locations: None,
                                    content: None,
                                    raw_input: None,
                                    raw_output: None,
                                    terminal_output_delta: None,
                                    terminal_meta_id: None,
                                    terminal_exit_code: None,
                                });
                                break;
                            }
                        }
                    }
                }
            }
            if sess.semantic.take_background_dirty() {
                ops.push(sess.background_tasks_replace_op());
            }
            self.emit_ops_immediately(&req.session_id, sess, ops);
            // Synchronously latch compaction cancellation, clear pending mid-turn compaction,
            // drop any buffered steer, and pause queued prompts on the child under this SAME
            // `sessions` lock before dropping the lock to run `cancel_session_turn_inner`,
            // closing any lock-gap race where compaction finishes and `pop_next_after_compaction`
            // resurrects queued/steered work or parent `backgroundTasks` before cancel acquires
            // `sessions`.
            if is_local_child {
                if let Some(child) = map.get_mut(&task_id) {
                    child.pending_compaction = None;
                    child.mid_turn_auto_compact_streak = 0;
                    if child.compacting {
                        child.compaction_interrupted = Some(CompactionInterrupt::UserCancelled);
                    }
                    let mut child_ops = Vec::new();
                    if child.steer_phase != SteerPhase::Idle || !child.steer_buffer.is_empty() {
                        child.steer_buffer.clear();
                        child.steer_phase = SteerPhase::Idle;
                        child_ops.push(child.steer_state_update_op());
                    }
                    if !child.queued_prompts.is_empty() && !child.is_queue_paused {
                        child.is_queue_paused = true;
                        child.queue_pause_reason = Some("cancelled".to_string());
                        child_ops.push(child.queue_replace_op());
                    }
                    self.emit_ops_immediately(&task_id, child, child_ops);
                }
            }
            is_local_child
        };

        if cancel_local_child {
            // Explicitly include detached background waiters so cancelling a soft-yielded local
            // child stops its background RPC and emits `orchestration.child_completed(cancelled)`.
            self.cancel_session_turn_inner(&task_id, true).await;
        }
        let mut extra = BTreeMap::new();
        extra.insert("sessionId".to_string(), json!(req.session_id));
        extra.insert("taskId".to_string(), json!(task_id));
        self.emit_ack_extra(
            corr_id,
            Some("background_task_cancelled".to_string()),
            None,
            extra,
        );
    }

    /// Handles an inbound cross-node `orchestration.child_completed` event forwarded by the Relay
    /// Hub. Updates local parent state and triggers opt-in parent LLM wakeup ONLY when
    /// `ev.parent_node_id` matches this node (or is omitted), without re-emitting
    /// `orchestration.child_completed` back onto the bus (`TD-002a`).
    pub(super) async fn handle_child_completed(&self, ev: ChildCompletedEvent) {
        if !self.is_local_parent_node(ev.parent_node_id.as_deref()) {
            return;
        }
        let mut map = self.inner.sessions.lock().await;
        self.deliver_child_completion_locked(&mut map, &ev);
    }

    /// Handles host-local `orchestration.wakeup.control` (`register`, `complete_sync`, `observe`)
    /// so caller-side First-Wins `dispatchId` and monotonic child-turn watermarks stay atomic
    /// with same-node and cross-node `orchestration.child_completed` delivery (`PLG-44`).
    pub(super) async fn handle_orchestration_wakeup_control(
        &self,
        corr_id: String,
        req: OrchestrationWakeupControlRequest,
    ) {
        let parent_sid = req.parent_session_id.trim();
        if parent_sid.is_empty() {
            self.emit_error(
                corr_id,
                "invalid_payload",
                "parentSessionId must not be empty".to_string(),
            );
            return;
        }
        let mut map = self.inner.sessions.lock().await;
        let released = {
            let Some(parent) = map.get_mut(parent_sid) else {
                self.emit_ack(corr_id, Some("wakeup_control_ignored".to_string()), None);
                return;
            };
            let effective_node = req
                .child_node_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| self.node_id());
            match req.action {
                OrchestrationWakeupControlAction::Register => {
                    if let Some(did) = req.dispatch_id.as_deref() {
                        parent.wakeup_gate.register_dispatch(did, req.wait_for_turn);
                    }
                    None
                }
                OrchestrationWakeupControlAction::CompleteSync => {
                    if let Some(did) = req.dispatch_id.as_deref() {
                        parent.wakeup_gate.complete_sync(
                            did,
                            req.completed,
                            self.node_id(),
                            req.child_node_id.as_deref(),
                            req.child_session_id.as_deref(),
                            req.observed_mainline_epoch,
                            req.observed_turn_index,
                        )
                    } else {
                        None
                    }
                }
                OrchestrationWakeupControlAction::Observe => {
                    if let (Some(child_sid), Some(turn_idx)) =
                        (req.child_session_id.as_deref(), req.observed_turn_index)
                    {
                        parent.wakeup_gate.record_observation(
                            effective_node,
                            child_sid,
                            req.observed_mainline_epoch.unwrap_or(0),
                            turn_idx,
                        );
                    }
                    None
                }
            }
        };
        if let Some(parked_ev) = released {
            self.deliver_child_completion_locked_inner(&mut map, &parked_ev, true);
        }
        self.emit_ack(corr_id, Some("wakeup_control_ok".to_string()), None);
    }

    /// Emits `orchestration.child_completed` onto the outbound event stream and, when the parent
    /// session resides on this node, delivers settlement / opt-in wakeup under the already-held
    /// `sessions` lock (preserving strict causal ordering before any follow-up turn reserves).
    pub(super) fn emit_and_deliver_child_completed_locked(
        &self,
        map: &mut HashMap<String, ManagedSession>,
        ev: ChildCompletedEvent,
    ) {
        let mut env = Envelope::new(
            new_msg_id(),
            "orchestration.child_completed",
            ev.completed_at.clone(),
            serde_json::to_value(&ev).unwrap_or_default(),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        self.emit(env);

        if self.is_local_parent_node(ev.parent_node_id.as_deref()) {
            self.deliver_child_completion_locked(map, &ev);
        }
    }

    /// Async wrapper for callers that already released `self.inner.sessions`.
    pub(super) async fn emit_and_deliver_child_completed(&self, ev: ChildCompletedEvent) {
        let mut map = self.inner.sessions.lock().await;
        self.emit_and_deliver_child_completed_locked(&mut map, ev);
    }

    /// Applies an `orchestration.child_completed` push event to a local parent session under
    /// an already-held `sessions` lock:
    /// 1. Always settles any matching tracked `backgroundTasks` entry and emits
    ///    `background_tasks_replace`.
    /// 2. Only when `ev.notify_parent_on_complete == true` (explicit opt-in), routes a compact
    ///    completion notification into the parent — starting a turn immediately ONLY if idle,
    ///    not queue-paused (E-Stop safe), and with an empty FIFO queue; otherwise enqueuing FIFO
    ///    into `queued_prompts` without interrupting any active turn or jumping ahead of queued
    ///    user prompts.
    fn deliver_child_completion_locked(
        &self,
        map: &mut HashMap<String, ManagedSession>,
        ev: &ChildCompletedEvent,
    ) {
        self.deliver_child_completion_locked_inner(map, ev, false);
    }

    pub(super) fn deliver_child_completion_locked_inner(
        &self,
        map: &mut HashMap<String, ManagedSession>,
        ev: &ChildCompletedEvent,
        gate_already_approved: bool,
    ) {
        if ev.parent_session_id.trim().is_empty()
            || ev.child_session_id.trim().is_empty()
            || ev.parent_session_id == ev.child_session_id
        {
            return;
        }

        let child_title = ev
            .child_title
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| {
                map.get(&ev.child_session_id)
                    .and_then(resolve_session_title)
            });
        let Some(parent) = map.get_mut(&ev.parent_session_id) else {
            return;
        };
        let bg_status = match ev.status {
            ChildCompletionStatus::Completed => BackgroundTaskStatus::Completed,
            ChildCompletionStatus::Failed => BackgroundTaskStatus::Failed,
            ChildCompletionStatus::Cancelled => BackgroundTaskStatus::Stopped,
        };
        let mut ops = Vec::new();
        parent
            .semantic
            .settle_background_task(&ev.child_session_id, bg_status);
        if parent.semantic.take_background_dirty() {
            ops.push(parent.background_tasks_replace_op());
        }

        let should_wake_parent = if !ev.notify_parent_on_complete {
            false
        } else if gate_already_approved {
            true
        } else {
            parent.wakeup_gate.evaluate_incoming(ev, self.node_id()) == WakeupGateDecision::Deliver
        };

        let dispatch_turn = if should_wake_parent {
            let status_label = match ev.status {
                ChildCompletionStatus::Completed => "completed",
                ChildCompletionStatus::Failed => "failed",
                ChildCompletionStatus::Cancelled => "cancelled",
            };
            let summary_trimmed = ev.summary.trim();
            let (entry_summary, entry_error) = match ev.status {
                ChildCompletionStatus::Failed => (
                    None,
                    (!summary_trimmed.is_empty()).then(|| summary_trimmed.to_string()),
                ),
                ChildCompletionStatus::Completed | ChildCompletionStatus::Cancelled => (
                    (!summary_trimmed.is_empty()).then(|| summary_trimmed.to_string()),
                    None,
                ),
            };
            let source_node_id = {
                let trimmed = ev.source_node_id.trim();
                if trimmed.is_empty() {
                    self.inner.config.node_id.clone()
                } else {
                    trimmed.to_string()
                }
            };
            let source_session_id = {
                let trimmed = ev.source_session_id.trim();
                if trimmed.is_empty() {
                    ev.child_session_id.clone()
                } else {
                    trimmed.to_string()
                }
            };
            let now = now_rfc3339();
            let entry_timestamp = if ev.completed_at.trim().is_empty() {
                now.as_str()
            } else {
                ev.completed_at.trim()
            };
            let cc_ops = parent.state.append_child_completion(
                ev.child_session_id.clone(),
                child_title.clone(),
                source_node_id.clone(),
                ev.status,
                entry_summary,
                entry_error,
                entry_timestamp,
                &now,
            );
            let child_completion_entry_id = cc_ops.first().and_then(|op| match op {
                TranscriptDeltaOp::EntryAppend { entry } => {
                    Some(crate::reducer::entry_id_of(entry).to_string())
                }
                _ => None,
            });
            ops.extend(cc_ops);
            let notification_text = if summary_trimmed.is_empty() {
                format!(
                    "[Child session {} ({}) {}]",
                    ev.child_session_id, source_node_id, status_label
                )
            } else {
                format!(
                    "[Child session {} ({}) {}]\n{}",
                    ev.child_session_id, source_node_id, status_label, summary_trimmed
                )
            };
            let item = QueuedPrompt {
                id: format!("q_{}", Uuid::new_v4().simple()),
                prompt: notification_text,
                blocks: Vec::new(),
                attachments: Vec::new(),
                invoked_skill_label: None,
                compat_notice: None,
                workflow_mode_name: None,
                sender_device_name: None,
                source_node_id: Some(source_node_id),
                source_session_id: Some(source_session_id),
                source_session_title: child_title,
                delegation_depth: None,
                delegation_chain: Vec::new(),
                notify_parent_on_complete: Some(false),
                dispatch_id: None,
                is_child_completion_notification: true,
                is_compaction_auto_continue: false,
                child_completion_entry_id,
                config_overrides: BTreeMap::new(),
                restore_config_after_turn: BTreeMap::new(),
                created_at: entry_timestamp.to_string(),
                suppress_user_entry: true,
                before_prompt_evaluated: false,
                turn_meta: None,
            };
            if let Some(reserved_gen) = (!parent.is_queue_paused
                && parent.queued_prompts.is_empty())
            .then(|| try_reserve_turn_status(parent))
            .flatten()
            {
                // Preserve any unsettled parent target if this parent is itself a soft-yielded
                // middle-tier child orchestrator waking on a grandchild completion.
                let _ = self.install_turn_parent_target(parent, &item, entry_timestamp);
                Some((ev.parent_session_id.clone(), item, reserved_gen))
            } else {
                parent.queued_prompts.push_back(item);
                parent.state.header.queued_prompt_count = parent.queued_prompts.len() as u32;
                ops.push(parent.queue_replace_op());
                None
            }
        } else {
            None
        };

        self.emit_ops_immediately(&ev.parent_session_id, parent, ops);

        if let Some((parent_sid, item, reserved_gen)) = dispatch_turn {
            let engine = self.clone();
            tokio::spawn(async move {
                engine.run_prompt_turn(parent_sid, item, reserved_gen).await;
            });
        }
    }
}

fn is_delegated_prompt(item: &QueuedPrompt) -> bool {
    item.source_session_id
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty())
        || item.delegation_depth.is_some_and(|d| d > 0)
        || item.delegation_chain.iter().any(|s| !s.trim().is_empty())
}

fn install_turn_parent_target_with_limits(
    sess: &mut ManagedSession,
    item: &QueuedPrompt,
    now: &str,
    max_summary_chars: usize,
    source_node_id: &str,
) -> (Option<ActiveChildParentTarget>, Option<ChildCompletedEvent>) {
    let new_target = resolve_turn_parent_target(sess, item);
    let prev_target = sess.active_turn_parent_target.take();
    let mut superseded_ev = None;
    let effective = match (prev_target, new_target) {
        (Some(prev), None)
            if item.is_child_completion_notification || item.is_compaction_auto_continue =>
        {
            // Either a grandchild completion notification waking a soft-yielded middle-tier
            // child orchestrator, OR an internal mid-turn auto-compaction continuation resuming
            // an interrupted delegated turn: keep the unsettled parent target intact so the
            // resumed turn settles exactly once to the original parent.
            Some(prev)
        }
        (Some(prev), Some(next))
            if prev.parent_session_id == next.parent_session_id
                && prev.parent_node_id == next.parent_node_id =>
        {
            // Same parent sent a follow-up turn while the prior turn was soft-yielded:
            // merge opt-in flag and settle once when the follow-up finishes.
            Some(ActiveChildParentTarget {
                parent_session_id: next.parent_session_id,
                parent_node_id: next.parent_node_id,
                notify_parent_on_complete: prev.notify_parent_on_complete
                    || next.notify_parent_on_complete,
                dispatch_id: next.dispatch_id.or(prev.dispatch_id),
                base_turn_count: prev.base_turn_count.min(next.base_turn_count),
            })
        }
        (Some(prev), next) => {
            // Unrelated foreground turn superseded a soft-yielded delegated turn:
            // emit the prior turn's completion using its assistant output before the
            // new turn appends its UserPrompt.
            superseded_ev = Some(build_child_completed_event(
                sess,
                prev,
                ChildCompletionStatus::Completed,
                None,
                now,
                max_summary_chars,
                source_node_id,
            ));
            next
        }
        (None, next) => next,
    };
    sess.active_turn_parent_target = effective.clone();
    (effective, superseded_ev)
}

/// Resolves the parent notification target for a child turn, enforcing strict anti-loop guards so
/// synthesized child-completion wakeups or internal compaction continuations NEVER bounce
/// `orchestration.child_completed` back to the child or cascade upstream (`TD-002a`).
pub(super) fn resolve_turn_parent_target(
    sess: &ManagedSession,
    item: &QueuedPrompt,
) -> Option<ActiveChildParentTarget> {
    if item.is_child_completion_notification
        || item.suppress_user_entry
        || item
            .turn_meta
            .as_ref()
            .is_some_and(crate::hub::HostTurnMeta::is_host)
    {
        return None;
    }
    let explicit_parent_sid = item
        .source_session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let header_parent_sid = sess
        .state
        .header
        .parent_session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let parent_session_id = explicit_parent_sid
        .or(header_parent_sid)
        .filter(|s| *s != sess.state.header.id.as_str())?
        .to_string();
    let explicit_source_node = item
        .source_node_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let inherit_session_parent_node =
        explicit_parent_sid.is_none() || explicit_parent_sid == header_parent_sid;
    let parent_node_id = explicit_source_node
        .or_else(|| {
            if inherit_session_parent_node {
                sess.parent_node_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            } else {
                None
            }
        })
        .map(str::to_string);
    // Non-delegated (human UI) turns still emit `orchestration.child_completed` so fleet/UI
    // panels stay synchronized, but never inherit sticky session-level parent LLM wakeup.
    let notify_parent_on_complete = if is_delegated_prompt(item) {
        item.notify_parent_on_complete
            .unwrap_or(sess.notify_parent_on_complete)
    } else {
        false
    };
    let dispatch_id = item
        .dispatch_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let base_turn_count = active_mainline_turn_count(sess);
    Some(ActiveChildParentTarget {
        parent_node_id,
        parent_session_id,
        notify_parent_on_complete,
        dispatch_id,
        base_turn_count,
    })
}

/// Constructs a bounded, schema-valid [`ChildCompletedEvent`] from a settling child session.
pub(super) fn build_child_completed_event(
    sess: &ManagedSession,
    target: ActiveChildParentTarget,
    status: ChildCompletionStatus,
    override_summary: Option<&str>,
    completed_at: &str,
    max_summary_chars: usize,
    source_node_id: &str,
) -> ChildCompletedEvent {
    let raw_summary = override_summary
        .map(str::to_string)
        .or_else(|| latest_mainline_assistant_text(sess))
        .unwrap_or_default();
    let summary = truncate_compact_summary(&raw_summary, max_summary_chars);
    let child_id = sess.state.header.id.clone();
    let child_title = resolve_session_title(sess);
    let current_turn_count = active_mainline_turn_count(sess);
    // Only stamp `child_turn_index` / `child_mainline_epoch` when this turn actually appended a
    // mainline `UserPrompt`. Pre-start failures/cancels omit them so they never collide with Turn N-1's watermark.
    let child_turn_index =
        (current_turn_count > target.base_turn_count).then_some(current_turn_count);
    let child_mainline_epoch = child_turn_index.map(|_| sess.state.mainline_epoch);
    ChildCompletedEvent {
        parent_node_id: target.parent_node_id,
        parent_session_id: target.parent_session_id,
        child_session_id: child_id.clone(),
        child_title,
        source_node_id: source_node_id.to_string(),
        source_session_id: child_id,
        status,
        summary,
        completed_at: completed_at.to_string(),
        notify_parent_on_complete: target.notify_parent_on_complete,
        dispatch_id: target.dispatch_id,
        child_turn_index,
        child_mainline_epoch,
    }
}

fn resolve_session_title(sess: &ManagedSession) -> Option<String> {
    sess.state
        .header
        .custom_title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            let t = sess.state.header.title.trim();
            (!t.is_empty()).then_some(t)
        })
        .map(str::to_string)
}

/// Returns the latest non-empty mainline assistant message produced within the CURRENT turn
/// (stopping at the most recent mainline `UserPrompt` so a tool-only Turn N never leaks
/// Turn N-1's stale reply as its completion summary).
pub(super) fn latest_mainline_assistant_text(sess: &ManagedSession) -> Option<String> {
    for entry in sess.state.entries.iter().rev() {
        match entry {
            TranscriptEntry::AssistantMessage {
                text,
                detached,
                branch_id,
                turn_meta,
                ..
            } if !*detached
                && branch_id.is_none()
                && !turn_meta
                    .as_ref()
                    .is_some_and(crate::hub::HostTurnMeta::is_host)
                && !text.trim().is_empty() =>
            {
                return Some(text.clone());
            }
            TranscriptEntry::UserPrompt {
                detached,
                branch_id,
                turn_meta,
                ..
            } if !*detached
                && branch_id.is_none()
                && !turn_meta
                    .as_ref()
                    .is_some_and(crate::hub::HostTurnMeta::is_host) =>
            {
                break;
            }
            _ => {}
        }
    }
    None
}

fn truncate_compact_summary(raw: &str, max_chars: usize) -> String {
    let normalized = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if max_chars == 0 || normalized.chars().count() <= max_chars {
        return normalized;
    }
    let keep = max_chars.saturating_sub(1);
    let mut out: String = normalized.chars().take(keep).collect();
    out.push('…');
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reducer::SessionState;

    fn make_session_with_entries(
        parent_id: Option<&str>,
        entries: Vec<TranscriptEntry>,
    ) -> ManagedSession {
        let mut state = SessionState::new(
            "child-1",
            Some("node-1".to_string()),
            None,
            "/repo",
            "agy",
            "Child",
            "2026-12-26T00:00:00Z",
        );
        state.header.parent_session_id = parent_id.map(str::to_string);
        state.entries = entries;
        ManagedSession::new(state, 1, Vec::new(), None, BTreeMap::new(), false)
    }

    fn make_prompt(
        src_sid: Option<&str>,
        src_node: Option<&str>,
        notify: Option<bool>,
        is_notif: bool,
    ) -> QueuedPrompt {
        QueuedPrompt {
            id: "q1".to_string(),
            prompt: "work".to_string(),
            source_node_id: src_node.map(str::to_string),
            source_session_id: src_sid.map(str::to_string),
            notify_parent_on_complete: notify,
            is_child_completion_notification: is_notif,
            is_compaction_auto_continue: false,
            suppress_user_entry: false,
            ..QueuedPrompt::auto_continue_after_compaction()
        }
    }

    #[test]
    fn latest_mainline_assistant_text_stops_at_current_turn_user_prompt() {
        let u1: TranscriptEntry = serde_json::from_value(json!({
            "type": "user_prompt",
            "id": "u1",
            "timestamp": "2026-12-26T00:00:01Z",
            "text": "Turn 1"
        }))
        .expect("u1");
        let a1: TranscriptEntry = serde_json::from_value(json!({
            "type": "assistant_message",
            "id": "a1",
            "timestamp": "2026-12-26T00:00:02Z",
            "text": "Stale Turn 1 reply",
            "isStreaming": false
        }))
        .expect("a1");
        let u2: TranscriptEntry = serde_json::from_value(json!({
            "type": "user_prompt",
            "id": "u2",
            "timestamp": "2026-12-26T00:00:03Z",
            "text": "Turn 2 tool-only"
        }))
        .expect("u2");

        let sess = make_session_with_entries(Some("parent-1"), vec![u1, a1, u2]);
        assert_eq!(latest_mainline_assistant_text(&sess), None);
    }

    #[test]
    fn truncate_compact_summary_normalizes_whitespace_and_bounds_chars() {
        assert_eq!(
            truncate_compact_summary("  hello\n\tworld  ", 50),
            "hello world"
        );
        let truncated = truncate_compact_summary("abcdefghij", 5);
        assert_eq!(truncated, "abcd…");
        assert_eq!(truncated.chars().count(), 5);
    }

    #[test]
    fn resolve_turn_parent_target_does_not_inherit_stale_remote_parent_node_for_distinct_caller() {
        let mut sess = make_session_with_entries(Some("parent-1"), Vec::new());
        sess.parent_node_id = Some("node-desktop-remote".to_string());
        sess.notify_parent_on_complete = false;

        // Distinct local caller (`source_node_id: None`) must NOT inherit stale remote `parent_node_id`.
        let local_distinct = resolve_turn_parent_target(
            &sess,
            &make_prompt(Some("parent-local"), None, Some(true), false),
        )
        .expect("target");
        assert_eq!(local_distinct.parent_session_id, "parent-local");
        assert_eq!(local_distinct.parent_node_id, None);
        assert!(local_distinct.notify_parent_on_complete);

        // Whitespace-only `source_session_id` falls back to session's original parent & remote node.
        let blank_src =
            resolve_turn_parent_target(&sess, &make_prompt(Some("   "), None, Some(true), false))
                .expect("fallback target");
        assert_eq!(blank_src.parent_session_id, "parent-1");
        assert_eq!(
            blank_src.parent_node_id.as_deref(),
            Some("node-desktop-remote")
        );

        // Matching original parent still inherits `sess.parent_node_id` when `source_node_id` omitted.
        let same_parent = resolve_turn_parent_target(
            &sess,
            &make_prompt(Some("parent-1"), None, Some(true), false),
        )
        .expect("same parent target");
        assert_eq!(same_parent.parent_session_id, "parent-1");
        assert_eq!(
            same_parent.parent_node_id.as_deref(),
            Some("node-desktop-remote")
        );
    }

    #[test]
    fn resolve_turn_parent_target_suppresses_wakeup_for_non_delegated_turns() {
        let mut sess = make_session_with_entries(Some("parent-1"), Vec::new());
        sess.parent_node_id = Some("node-desktop-1".to_string());
        sess.notify_parent_on_complete = true;

        // 1. Non-delegated human turn (`source_session_id: None`, `notify: None`) still routes
        //    `orchestration.child_completed` to parent for UI updates, but forces wakeup `false`.
        let human_turn = resolve_turn_parent_target(&sess, &make_prompt(None, None, None, false))
            .expect("human turn still emits child_completed");
        assert_eq!(human_turn.parent_session_id, "parent-1");
        assert_eq!(human_turn.parent_node_id.as_deref(), Some("node-desktop-1"));
        assert!(
            !human_turn.notify_parent_on_complete,
            "non-delegated turn must not inherit sticky session notify_parent_on_complete"
        );

        // 2. Whitespace-only `source_session_id` without delegation metadata also forces wakeup `false`.
        let blank_src =
            resolve_turn_parent_target(&sess, &make_prompt(Some("   "), None, Some(true), false))
                .expect("blank source still emits child_completed");
        assert_eq!(blank_src.parent_session_id, "parent-1");
        assert!(
            !blank_src.notify_parent_on_complete,
            "non-delegated turn without source_session_id must never wake parent"
        );

        // 3. Delegated turn with `source_session_id` and `notify: None` inherits session default `true`.
        let delegated_default =
            resolve_turn_parent_target(&sess, &make_prompt(Some("parent-1"), None, None, false))
                .expect("delegated default target");
        assert_eq!(delegated_default.parent_session_id, "parent-1");
        assert!(delegated_default.notify_parent_on_complete);

        // 4. Delegated turn with explicit `notify: Some(false)` overrides session default `true`.
        let delegated_opt_out = resolve_turn_parent_target(
            &sess,
            &make_prompt(Some("parent-1"), None, Some(false), false),
        )
        .expect("delegated opt-out target");
        assert!(!delegated_opt_out.notify_parent_on_complete);

        // 5. Non-delegated human turn following a soft-yielded delegated turn merges onto the
        //    same unsettled parent target without prematurely emitting a superseded event,
        //    preserving the original delegated turn's `notify_parent_on_complete == true` and
        //    `dispatch_id` so the parent receives the final settled result once.
        let now = "2027-01-01T00:00:00Z";
        sess.active_turn_parent_target = Some(ActiveChildParentTarget {
            parent_node_id: Some("node-desktop-1".to_string()),
            parent_session_id: "parent-1".to_string(),
            notify_parent_on_complete: true,
            dispatch_id: Some("disp-soft".to_string()),
            base_turn_count: 0,
        });
        let (effective, superseded) = install_turn_parent_target_with_limits(
            &mut sess,
            &make_prompt(None, None, None, false),
            now,
            500,
            "node-desktop-1",
        );
        assert!(
            superseded.is_none(),
            "human interjection during soft-yield must merge without premature superseded settlement"
        );
        let effective = effective.expect("merged parent target");
        assert_eq!(effective.parent_session_id, "parent-1");
        assert!(
            effective.notify_parent_on_complete,
            "merged target must retain unsettled delegated turn's wakeup opt-in"
        );
        assert_eq!(
            effective.dispatch_id.as_deref(),
            Some("disp-soft"),
            "merged target must preserve original delegated turn's dispatch_id"
        );
    }

    #[test]
    fn install_turn_parent_target_handles_supersede_same_parent_merge_and_grandchild_wakeup() {
        let now = "2026-12-26T02:00:00Z";
        let a1: TranscriptEntry = serde_json::from_value(json!({
            "type": "assistant_message",
            "id": "a1",
            "timestamp": now,
            "text": "Turn 1 delegated result.",
            "isStreaming": false
        }))
        .expect("a1");

        // 1. Unrelated foreground turn supersedes a soft-yielded delegated turn and emits Turn 1 summary.
        let mut sess = make_session_with_entries(None, vec![a1]);
        sess.active_turn_parent_target = Some(ActiveChildParentTarget {
            parent_node_id: Some("node-1".to_string()),
            parent_session_id: "parent-a".to_string(),
            notify_parent_on_complete: false,
            dispatch_id: None,
            base_turn_count: 0,
        });
        let (eff, superseded) = install_turn_parent_target_with_limits(
            &mut sess,
            &make_prompt(None, None, None, false),
            now,
            500,
            "node-1",
        );
        assert!(eff.is_none());
        let ev = superseded.expect("superseded event");
        assert_eq!(ev.parent_session_id, "parent-a");
        assert_eq!(ev.status, ChildCompletionStatus::Completed);
        assert_eq!(ev.summary, "Turn 1 delegated result.");

        // 2. Same-parent follow-up merges opt-in flag (`false || true => true`) without double-emitting.
        sess.active_turn_parent_target = Some(ActiveChildParentTarget {
            parent_node_id: Some("node-1".to_string()),
            parent_session_id: "parent-a".to_string(),
            notify_parent_on_complete: false,
            dispatch_id: None,
            base_turn_count: 0,
        });
        let (merged, superseded2) = install_turn_parent_target_with_limits(
            &mut sess,
            &make_prompt(Some("parent-a"), Some("node-1"), Some(true), false),
            now,
            500,
            "node-1",
        );
        assert!(superseded2.is_none());
        assert!(merged.expect("merged").notify_parent_on_complete);

        // 3. Grandchild completion wakeup preserves middle-tier child's unsettled parent target.
        let (preserved, superseded3) = install_turn_parent_target_with_limits(
            &mut sess,
            &make_prompt(Some("grandchild-1"), Some("node-2"), Some(false), true),
            now,
            500,
            "node-1",
        );
        assert!(superseded3.is_none());
        let preserved = preserved.expect("preserved target");
        assert_eq!(preserved.parent_session_id, "parent-a");
        assert!(preserved.notify_parent_on_complete);

        // 4. Internal mid-turn auto-compaction continuation preserves the interrupted turn's
        //    parent target verbatim without prematurely superseding it, and never fabricates a
        //    new parent target when none was active.
        let (compact_preserved, superseded4) = install_turn_parent_target_with_limits(
            &mut sess,
            &QueuedPrompt::auto_continue_after_compaction(),
            now,
            500,
            "node-1",
        );
        assert!(superseded4.is_none());
        let compact_preserved = compact_preserved.expect("compaction preserved target");
        assert_eq!(compact_preserved.parent_session_id, "parent-a");
        assert_eq!(compact_preserved.parent_node_id.as_deref(), Some("node-1"));
        assert!(compact_preserved.notify_parent_on_complete);

        let mut sess_no_target = make_session_with_entries(Some("parent-a"), Vec::new());
        let (no_target_eff, no_target_sup) = install_turn_parent_target_with_limits(
            &mut sess_no_target,
            &QueuedPrompt::auto_continue_after_compaction(),
            now,
            500,
            "node-1",
        );
        assert!(no_target_eff.is_none());
        assert!(no_target_sup.is_none());
    }

    #[test]
    fn parent_wakeup_gate_enforces_first_wins_sync_parking_timeout_handover_and_watermark() {
        let mut gate = ParentWakeupGate::default();
        let make_ev = |dispatch_id: Option<&str>,
                       child_turn_index: Option<u32>,
                       child_mainline_epoch: Option<u64>,
                       source_node: &str| ChildCompletedEvent {
            parent_node_id: Some("node-parent".to_string()),
            parent_session_id: "parent-1".to_string(),
            child_session_id: "child-1".to_string(),
            child_title: Some("Worker".to_string()),
            source_node_id: source_node.to_string(),
            source_session_id: "child-1".to_string(),
            status: ChildCompletionStatus::Completed,
            summary: "Done".to_string(),
            completed_at: "2027-01-01T00:00:00Z".to_string(),
            notify_parent_on_complete: true,
            dispatch_id: dispatch_id.map(str::to_string),
            child_turn_index,
            child_mainline_epoch,
        };

        // 1. SyncWaiting parks racing child_completed; sync completion consumes dispatchId,
        //    drops parked event, and preserves parked `source_node_id` when child_node_id is omitted.
        gate.register_dispatch("disp-sync-ok", true);
        let ev1 = make_ev(Some("disp-sync-ok"), Some(1), Some(0), "node-child");
        assert_eq!(
            gate.evaluate_incoming(&ev1, "node-parent"),
            WakeupGateDecision::Park
        );
        let released = gate.complete_sync(
            "disp-sync-ok",
            true,
            "node-parent",
            None,
            Some("child-1"),
            None,
            Some(1),
        );
        assert!(released.is_none());
        // Late duplicate with same dispatchId is suppressed.
        assert_eq!(
            gate.evaluate_incoming(&ev1, "node-parent"),
            WakeupGateDecision::Suppress
        );
        // Watermark was recorded under parked `node-child` (not `node-parent`).
        assert_eq!(
            gate.evaluate_incoming(
                &make_ev(Some("disp-after-sync-1"), Some(1), Some(0), "node-child"),
                "node-parent",
            ),
            WakeupGateDecision::Suppress
        );

        // 2. SyncWaiting timeout (completed=false) releases parked event once, using local_node_id
        //    to normalize empty source_node_id without mis-attributing to a remote child_node_id.
        gate.register_dispatch("disp-sync-timeout", true);
        let ev2 = make_ev(Some("disp-sync-timeout"), Some(2), Some(0), "");
        assert_eq!(
            gate.evaluate_incoming(&ev2, "node-parent"),
            WakeupGateDecision::Park
        );
        let released2 = gate.complete_sync(
            "disp-sync-timeout",
            false,
            "node-parent",
            Some("node-other"),
            Some("child-1"),
            None,
            None,
        );
        assert_eq!(released2, Some(ev2.clone()));
        assert_eq!(
            gate.evaluate_incoming(&ev2, "node-parent"),
            WakeupGateDecision::Suppress
        );

        // 3. Monotonic High-Water Mark: read_session observed settled Turn 4 (epoch 0) ->
        //    delayed Turn 3 & 4 suppressed, Turn 5 delivered.
        gate.record_observation("node-child", "child-1", 0, 4);
        assert_eq!(
            gate.evaluate_incoming(
                &make_ev(Some("disp-stale-3"), Some(3), Some(0), "node-child"),
                "node-parent",
            ),
            WakeupGateDecision::Suppress
        );
        assert_eq!(
            gate.evaluate_incoming(
                &make_ev(Some("disp-stale-4"), Some(4), Some(0), "node-child"),
                "node-parent",
            ),
            WakeupGateDecision::Suppress
        );
        assert_eq!(
            gate.evaluate_incoming(
                &make_ev(Some("disp-fresh-5"), Some(5), Some(0), "node-child"),
                "node-parent",
            ),
            WakeupGateDecision::Deliver
        );
        // Re-delivering Turn 5 even without dispatchId is suppressed by the advanced watermark.
        assert_eq!(
            gate.evaluate_incoming(
                &make_ev(None, Some(5), Some(0), "node-child"),
                "node-parent",
            ),
            WakeupGateDecision::Suppress
        );

        // 4. Mainline reset advances `child_mainline_epoch` (0 -> 1): post-reset Turn 2 is NOT
        //    suppressed by epoch-0 Turn 5, while late epoch-0 Turn 6 IS suppressed by epoch-1 Turn 2.
        assert_eq!(
            gate.evaluate_incoming(
                &make_ev(Some("disp-reset-e1-t2"), Some(2), Some(1), "node-child"),
                "node-parent",
            ),
            WakeupGateDecision::Deliver
        );
        assert_eq!(
            gate.evaluate_incoming(
                &make_ev(Some("disp-late-e0-t6"), Some(6), Some(0), "node-child"),
                "node-parent",
            ),
            WakeupGateDecision::Suppress
        );

        // 5. Pre-UserPrompt failure omits `child_turn_index` (`None`): never collides with Turn N-1 watermark.
        assert_eq!(
            gate.evaluate_incoming(
                &make_ev(Some("disp-prestart-fail"), None, None, "node-child"),
                "node-parent",
            ),
            WakeupGateDecision::Deliver
        );
    }

    #[test]
    fn build_child_completed_event_omits_turn_index_when_turn_failed_before_user_prompt() {
        let u1: TranscriptEntry = serde_json::from_value(json!({
            "type": "user_prompt",
            "id": "u1",
            "timestamp": "2027-01-01T00:00:01Z",
            "text": "Turn 1"
        }))
        .expect("u1");
        let mut sess = make_session_with_entries(Some("parent-1"), vec![u1]);
        sess.state.mainline_epoch = 2;
        let target_pre_prompt = ActiveChildParentTarget {
            parent_node_id: Some("node-1".to_string()),
            parent_session_id: "parent-1".to_string(),
            notify_parent_on_complete: true,
            dispatch_id: Some("disp-fail".to_string()),
            base_turn_count: 1,
        };
        let ev_fail = build_child_completed_event(
            &sess,
            target_pre_prompt,
            ChildCompletionStatus::Failed,
            Some("before_prompt hook rejected"),
            "2027-01-01T00:00:02Z",
            500,
            "node-1",
        );
        assert_eq!(ev_fail.child_turn_index, None);
        assert_eq!(ev_fail.child_mainline_epoch, None);

        let target_after_prompt = ActiveChildParentTarget {
            parent_node_id: Some("node-1".to_string()),
            parent_session_id: "parent-1".to_string(),
            notify_parent_on_complete: true,
            dispatch_id: Some("disp-ok".to_string()),
            base_turn_count: 0,
        };
        let ev_ok = build_child_completed_event(
            &sess,
            target_after_prompt,
            ChildCompletionStatus::Completed,
            Some("done"),
            "2027-01-01T00:00:03Z",
            500,
            "node-1",
        );
        assert_eq!(ev_ok.child_turn_index, Some(1));
        assert_eq!(ev_ok.child_mainline_epoch, Some(2));
    }

    #[test]
    fn active_mainline_turn_count_excludes_detached_branch_and_host_turns() {
        let u1: TranscriptEntry = serde_json::from_value(json!({
            "type": "user_prompt",
            "id": "u1",
            "timestamp": "2027-01-01T00:00:01Z",
            "text": "Turn 1"
        }))
        .expect("u1");
        let u_detached: TranscriptEntry = serde_json::from_value(json!({
            "type": "user_prompt",
            "id": "u_det",
            "timestamp": "2027-01-01T00:00:02Z",
            "text": "Detached",
            "detached": true
        }))
        .expect("u_det");
        let u_branch: TranscriptEntry = serde_json::from_value(json!({
            "type": "user_prompt",
            "id": "u_br",
            "timestamp": "2027-01-01T00:00:03Z",
            "text": "Branch",
            "branchId": "br-1"
        }))
        .expect("u_br");
        let u_host: TranscriptEntry = serde_json::from_value(json!({
            "type": "user_prompt",
            "id": "u_host",
            "timestamp": "2027-01-01T00:00:04Z",
            "text": "Maintenance",
            "turnMeta": { "origin": "host", "hostTurnId": "ht-1" }
        }))
        .expect("u_host");
        let u2: TranscriptEntry = serde_json::from_value(json!({
            "type": "user_prompt",
            "id": "u2",
            "timestamp": "2027-01-01T00:00:05Z",
            "text": "Turn 2"
        }))
        .expect("u2");

        let sess =
            make_session_with_entries(Some("parent-1"), vec![u1, u_detached, u_branch, u_host, u2]);
        assert_eq!(active_mainline_turn_count(&sess), 2);
    }
}
