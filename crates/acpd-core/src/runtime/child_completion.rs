//! Detached background task cancellation and asynchronous `orchestration.child_completed`
//! emission/delivery (`TD-002a`).
//!
//! Strictly separate from synchronous ADR 0008 `host.hook.invoke` gates:
//! - `orchestration.child_completed` is ALWAYS emitted onto the outbound event bus so the
//!   Relay Hub and connected clients update fleet/child UI immediately with zero polling.
//! - Parent LLM auto-wakeup is strictly opt-in (`notifyParentOnComplete == true`), respects
//!   E-Stop / paused queues (`is_queue_paused`) and FIFO ordering, and carries an anti-loop
//!   guard (`is_child_completion_notification`) preventing wakeup turns from re-emitting.

use std::collections::{BTreeMap, HashMap};

use serde_json::json;
use uuid::Uuid;

use crate::hub::{
    BackgroundTaskKind, BackgroundTaskRecord, BackgroundTaskStatus, ChildCompletedEvent,
    ChildCompletionStatus, Envelope, SessionBackgroundTaskCancelRequest, SessionStatus, SteerPhase,
    TranscriptDeltaOp, TranscriptEntry,
};

use super::prompt::try_reserve_turn_status;
use super::{
    new_msg_id, now_rfc3339, AcpdEngine, ActiveChildParentTarget, CompactionInterrupt,
    ManagedSession, QueuedPrompt,
};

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

        let dispatch_turn = if ev.notify_parent_on_complete {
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
    let notify_parent_on_complete = item
        .notify_parent_on_complete
        .unwrap_or(sess.notify_parent_on_complete);
    Some(ActiveChildParentTarget {
        parent_node_id,
        parent_session_id,
        notify_parent_on_complete,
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
fn latest_mainline_assistant_text(sess: &ManagedSession) -> Option<String> {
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
}
