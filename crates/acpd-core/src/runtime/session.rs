//! Session lifecycle CRUD, stateless hydration, forking, provider switching, subscriptions, and snapshots.

use std::collections::BTreeMap;

use serde_json::json;
use uuid::Uuid;

use crate::config::HostPolicy;
use crate::error::AcpdError;
use crate::hub::{
    AgentActivityState, ApprovalRequestedEvent, ChildCompletionStatus, Envelope, GoalControlAction,
    SessionConfigSetRequest, SessionCreateRequest, SessionDiffsReadRequest, SessionDiffsResult,
    SessionDisconnectRequest, SessionEntryAppendRequest, SessionForkRequest,
    SessionGoalControlRequest, SessionHeader, SessionHydrateRequest, SessionIdRequest,
    SessionListResult, SessionSearchHit, SessionSearchRequest, SessionSearchResult,
    SessionSnapshotEvent, SessionStatus, SessionSubscribeRequest, SessionSwitchProviderRequest,
    SessionUnsubscribeRequest, SessionUpdateRequest, SteerPhase, TranscriptDeltaOp,
    TranscriptEntry,
};
use crate::now_rfc3339;
use crate::provider::{AgentConfigSlot, ConfigSlotsConfig};
use crate::reducer::{
    entry_branch_id, entry_id_of, entry_is_detached, entry_searchable_text, SessionState,
};
use crate::sync::ReplayDecision;

use super::inventory::{
    apply_preferences_to_config_options, project_config_options_for_model, sort_session_headers,
};
use super::{
    new_msg_id, AcpdEngine, CompactionInterrupt, LiveAgentHandle, ManagedSession, QueuedPrompt,
    TurnInterrupt,
};

impl AcpdEngine {
    pub(super) async fn handle_session_list(&self, corr_id: String) {
        let mut sessions: Vec<SessionHeader> = self
            .inner
            .sessions
            .lock()
            .await
            .values()
            .map(|s| s.state.header.clone())
            .collect();
        sort_session_headers(&mut sessions);
        self.emit_typed(
            "session.list.result",
            Some(corr_id),
            &SessionListResult { sessions },
        );
    }

    pub(super) async fn handle_session_unsubscribe(&self, req: SessionUnsubscribeRequest) {
        let mut map = self.inner.sessions.lock().await;
        if let Some(sess) = map.get_mut(&req.session_id) {
            sess.subscribers = sess.subscribers.saturating_sub(1);
        }
    }

    pub(super) async fn handle_session_create(&self, corr_id: String, req: SessionCreateRequest) {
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
        let workspace_path = req.workspace_path.unwrap_or_default();
        if req.create_folder_if_missing && !workspace_path.trim().is_empty() {
            let _ = std::fs::create_dir_all(&workspace_path);
        }
        let explicit_title = req
            .title
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let title = explicit_title
            .clone()
            .unwrap_or_else(|| "New Session".to_string());
        let session_id = req
            .session_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("sess_{}", Uuid::new_v4().simple()));
        let now = now_rfc3339();

        let preferred_model_id = req
            .model_id
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let preferred_thought_level = req
            .thought_level
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let preferred_mode_id = req
            .mode_id
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let bypass_mode_id = self
            .inner
            .config
            .host_policy
            .bypass_permissions_mode_id
            .as_str();
        let bypass_permissions =
            req.bypass_permissions || preferred_mode_id.as_deref() == Some(bypass_mode_id);

        let mut state = SessionState::new(
            session_id.clone(),
            Some(self.inner.config.node_id.clone()),
            req.project_id,
            workspace_path,
            agent_id.clone(),
            title,
            &now,
        );
        if let Some(custom) = explicit_title.filter(|t| !crate::reducer::is_placeholder_title(t)) {
            state.header.custom_title = Some(custom);
        }
        state.header.parent_session_id = req
            .parent_session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let config_slots = self
            .find_manifest(&agent_id)
            .await
            .map(|m| m.config_slots)
            .unwrap_or_default();
        if !req.config_options.is_empty() {
            state.config_options = req.config_options;
        } else {
            let cached_agent = {
                let agents = self.inner.agents.lock().await;
                agents.iter().find(|a| a.id == agent_id).cloned()
            };
            if let Some(agent) = cached_agent {
                if !agent.config_options.is_empty() {
                    state.config_options = project_config_options_for_model(
                        &agent.config_options,
                        &agent.model_config_options,
                        preferred_model_id.as_deref(),
                        &config_slots,
                    );
                }
                if req.available_commands.is_empty() && !agent.available_commands.is_empty() {
                    state.available_commands = agent.available_commands;
                }
            }
        }
        if !req.available_commands.is_empty() {
            state.available_commands = req.available_commands;
        }
        apply_preferences_to_config_options(
            &mut state.config_options,
            preferred_model_id.as_deref(),
            preferred_thought_level.as_deref(),
            preferred_mode_id.as_deref(),
            &config_slots,
        );
        if !state.config_options.is_empty() {
            state.refresh_header_config_fields_with_slots(&config_slots);
        }
        if let Some(ref m) = preferred_model_id {
            state.header.current_model_id = Some(m.clone());
        }
        if bypass_permissions {
            state.header.current_mode_id = Some(bypass_mode_id.to_string());
        } else if let Some(ref mode) = preferred_mode_id {
            state.header.current_mode_id = Some(mode.clone());
        }
        let header = state.header.clone();

        {
            let mut managed = ManagedSession::new(
                state,
                self.inner.config.coalesce_window_ms,
                req.mcp_servers,
                req.system_prompt,
                req.env_overrides,
                bypass_permissions,
            );
            managed.preferred_model_id = preferred_model_id;
            managed.preferred_thought_level = preferred_thought_level;
            managed.preferred_mode_id = preferred_mode_id;
            if let Some(policy) = req.compaction_policy {
                managed.compaction_policy = policy;
                managed.state.usage.effective_compact_limit = managed
                    .compaction_policy
                    .resolve_effective_limit(managed.state.usage.context_size);
            }
            managed.hook_subscriptions = req.hook_subscriptions;
            managed.parent_node_id = req
                .parent_node_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            managed.notify_parent_on_complete = req.notify_parent_on_complete;
            let mut map = self.inner.sessions.lock().await;
            map.insert(session_id, managed);
        }

        self.emit_ack(corr_id, Some("session_created".to_string()), Some(header));
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    pub(super) async fn handle_session_hydrate(&self, corr_id: String, req: SessionHydrateRequest) {
        let now = now_rfc3339();
        let title = if !req.title.trim().is_empty() {
            req.title.clone()
        } else {
            req.custom_title
                .clone()
                .unwrap_or_else(|| "Session".to_string())
        };
        let mut state = SessionState::new(
            req.session_id.clone(),
            Some(self.inner.config.node_id.clone()),
            req.project_id,
            req.workspace_path,
            req.agent_id.clone(),
            title,
            req.created_at.as_deref().unwrap_or(&now),
        );
        state.header.custom_title = req
            .custom_title
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty() && !crate::reducer::is_placeholder_title(t));
        state.header.pinned = req.pinned;
        state.header.is_cold_restored = true;
        state.header.parent_session_id = req.parent_session_id;
        if !req.participating_agent_ids.is_empty() {
            state.header.participating_agent_ids = req.participating_agent_ids;
        }
        if let Some(updated) = req.updated_at {
            state.header.updated_at = Some(updated);
        }
        state.entries = req.entries;
        // Cold-hydrated sessions have no live upstream agent; settle any lingering open
        // mainline entries (e.g. compaction/tool_call/streaming text) so nothing resurrects
        // wedged in `in_progress`.
        let _ = state.finalize_all_open_entries(&now, crate::acp::ToolCallStatus::Failed);
        state.mainline_epoch = req.mainline_epoch;
        state.side_branches = req.side_branches;
        sanitize_cold_restored_branches(&mut state, &now);
        state.branch_handles = req.branch_handles;
        state.subagents = req.subagents;
        for sub in &mut state.subagents {
            if sub.status == crate::hub::SubagentStatus::Running {
                sub.status = crate::hub::SubagentStatus::Cancelled;
                if sub.completed_at.is_none() {
                    sub.completed_at = Some(now.clone());
                }
            }
        }
        state.refresh_branch_header_fields();
        let hydrate_manifest = self.find_manifest(&req.agent_id).await;
        let hydrate_slots = hydrate_manifest
            .as_ref()
            .map(|m| &m.config_slots)
            .unwrap_or_else(|| ConfigSlotsConfig::standard_defaults());
        state.plan = req.plan;
        state.config_options = req.config_options;
        state.refresh_header_config_fields_with_slots(hydrate_slots);
        state.available_commands = req.available_commands;
        if let Some(usage) = req.usage {
            let mut usage = *usage;
            usage.compaction_in_progress = false;
            usage.live_tps = None;
            state.usage = usage;
        }
        state.seq = req.initial_seq;
        state.sync_entry_counter_from_hydrated();

        let mut managed = ManagedSession::new(
            state,
            self.inner.config.coalesce_window_ms,
            req.mcp_servers,
            req.system_prompt,
            req.env_overrides,
            req.bypass_permissions,
        );
        managed.provider_affinities = req.provider_affinities;
        managed.hydrated_fallback_summary = req.handoff_summary;
        managed.queued_prompts = req
            .queued_prompts
            .into_iter()
            .map(QueuedPrompt::from_record)
            .collect();
        // Pair cold-hydrated child-completion wakeups 1:1 backward against active mainline
        // `TranscriptEntry::ChildCompletion` entries so multi-item queues never prematurely
        // inject still-queued completions into earlier turns' handoff summaries.
        {
            let mut claimed_cc_ids = std::collections::HashSet::new();
            for q in managed.queued_prompts.iter_mut().rev() {
                if !q.is_child_completion_notification || q.child_completion_entry_id.is_some() {
                    continue;
                }
                let target_child_id = q.source_session_id.as_deref();
                if let Some(matched_id) = managed.state.entries.iter().rev().find_map(|e| match e {
                    TranscriptEntry::ChildCompletion {
                        id,
                        child_session_id,
                        branch_id: None,
                        detached: false,
                        ..
                    } if !claimed_cc_ids.contains(id.as_str())
                        && (target_child_id.is_none()
                            || target_child_id == Some(child_session_id.as_str())) =>
                    {
                        Some(id.clone())
                    }
                    _ => None,
                }) {
                    claimed_cc_ids.insert(matched_id.clone());
                    q.child_completion_entry_id = Some(matched_id);
                }
            }
        }
        managed.is_queue_paused = req.is_queue_paused;
        managed.queue_pause_reason = req.queue_pause_reason;
        if let Some(policy) = req.compaction_policy {
            managed.compaction_policy = policy;
            managed.state.usage.effective_compact_limit = managed
                .compaction_policy
                .resolve_effective_limit(managed.state.usage.context_size);
        }
        managed.hook_subscriptions = req.hook_subscriptions;
        managed.parent_node_id = req
            .parent_node_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        managed.notify_parent_on_complete = req.notify_parent_on_complete;
        managed.state.header.queued_prompt_count = managed.queued_prompts.len() as u32;
        if let Some(manifest) = hydrate_manifest {
            managed
                .semantic
                .set_background_tool_names(manifest.extensions.background_tool_names);
        }
        let header = managed.state.header.clone();

        let (old_handles, teardown_guard, had_old, drained_approvals) = {
            let mut map = self.inner.sessions.lock().await;
            let mut handles = Vec::new();
            let (had_old, drained) = if let Some(mut old) = map.remove(&req.session_id) {
                // Preserve strictly monotonic generations & connection IDs across replacement
                // so in-flight tasks from the displaced session cannot suffer ABA collisions.
                managed.active_turn_gen = old.active_turn_gen.wrapping_add(1);
                managed.compaction_gen = old.compaction_gen.wrapping_add(1);
                managed.next_conn_id = old.next_conn_id.wrapping_add(1);
                if let Some(tx) = old.active_compaction_cancel.take() {
                    let _ = tx.send(CompactionInterrupt::Disconnected);
                }
                if let Some(tx) = old.active_turn_cancel.take() {
                    let _ = tx.send(TurnInterrupt::Disconnected);
                }
                if let Some(live) = old.detach_live() {
                    handles.push(live);
                }
                for (_, branch_live) in old.live_branches.drain() {
                    handles.push(branch_live);
                }
                let drained = self
                    .drain_pending_approvals_under_sessions_lock(&req.session_id)
                    .await;
                (true, drained)
            } else {
                (false, Vec::new())
            };
            map.insert(req.session_id.clone(), managed);
            let teardown_guard = (!handles.is_empty()).then(|| self.begin_in_flight_teardown());
            (handles, teardown_guard, had_old, drained)
        };
        if !drained_approvals.is_empty() {
            self.finish_cancelled_approvals(drained_approvals).await;
        }
        if had_old {
            self.cancel_pending_hooks_for_session(&req.session_id).await;
        }
        Self::finish_teardown_handles(old_handles, teardown_guard).await;

        self.emit_ack(corr_id, Some("session_hydrated".to_string()), Some(header));
    }

    pub(super) async fn handle_session_update(&self, corr_id: String, req: SessionUpdateRequest) {
        let mut disconnect_live: Option<LiveAgentHandle> = None;
        let (header, teardown_guard) = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let mut ops = Vec::new();
            if let Some(title) = req.title {
                let trimmed = title.trim().to_string();
                if !trimmed.is_empty() {
                    sess.state.header.custom_title = Some(trimmed.clone());
                    sess.state.header.title = trimmed.clone();
                    ops.push(TranscriptDeltaOp::TitleUpdate { title: trimmed });
                }
            }
            if let Some(pinned) = req.pinned {
                sess.state.header.pinned = pinned;
            }
            if let Some(ws) = req.workspace_path {
                if sess.state.header.workspace_path != ws {
                    sess.state.header.workspace_path = ws.clone();
                    sess.state.header.has_workspace = !ws.trim().is_empty();
                    disconnect_live = sess.detach_live();
                }
            }
            if let Some(mcp) = req.mcp_servers {
                if sess.mcp_servers != mcp {
                    sess.mcp_servers = mcp;
                    if disconnect_live.is_none() {
                        disconnect_live = sess.detach_live();
                    }
                }
            }
            if let Some(sp) = req.system_prompt {
                if sess.system_prompt.as_ref() != Some(&sp) {
                    sess.system_prompt = if sp.is_null() { None } else { Some(sp) };
                    if disconnect_live.is_none() {
                        disconnect_live = sess.detach_live();
                    }
                }
            }
            if let Some(env_ov) = req.env_overrides {
                if sess.env_overrides != env_ov {
                    sess.env_overrides = env_ov;
                    if disconnect_live.is_none() {
                        disconnect_live = sess.detach_live();
                    }
                }
            }
            if disconnect_live.is_some() {
                sess.native_auto_compact_env_injected = false;
                sess.pending_compaction = None;
                sess.mid_turn_auto_compact_streak = 0;
                let now = now_rfc3339();
                ops.extend(
                    sess.state
                        .finalize_all_open_entries(&now, crate::acp::ToolCallStatus::Failed),
                );
                if sess.semantic.take_background_dirty() {
                    ops.push(sess.background_tasks_replace_op());
                }
            }
            if let Some(bypass) = req.bypass_permissions {
                sess.bypass_permissions = bypass;
            }
            if let Some(policy) = req.compaction_policy {
                // Explicit `session.update` with `compactionPolicy` always re-arms
                // session auto-compaction even if the policy value is unchanged.
                sess.auto_compact_halted = false;
                if sess.compaction_policy != policy {
                    let ctx = sess.state.usage.context_size;
                    sess.compaction_policy = policy;
                    let resolved = sess
                        .compaction_policy
                        .resolve_effective_limit(ctx)
                        .or(sess.upstream_effective_compact_limit);
                    if sess.state.usage.effective_compact_limit != resolved {
                        sess.state.usage.effective_compact_limit = resolved;
                        ops.push(TranscriptDeltaOp::UsageUpdate {
                            usage: sess.state.usage.clone(),
                        });
                    }
                    // Reset anti-loop guard when user intentionally changes budget policy.
                    // Track 2 enforces the updated budget immediately (at tool boundaries or
                    // turn end) without killing the live agent subprocess; Track 1 native env
                    // overrides apply on the next fresh spawn.
                    sess.last_auto_compacted_context_used = None;
                    sess.native_auto_compact_env_injected = false;
                    sess.mid_turn_auto_compact_streak = 0;
                }
            }
            if let Some(subs) = req.hook_subscriptions {
                sess.hook_subscriptions = subs;
            }
            // Control-plane metadata updates preserve `header.updated_at`; only conversational
            // content activity or initial creation advances it.
            self.push_ops_and_maybe_flush(sess, ops);
            if let Some(batch) = sess.coalescer.flush(&req.session_id, sess.state.next_seq()) {
                sess.delta_ring.push(batch.clone());
                self.emit_delta(batch);
            }
            let teardown_guard = disconnect_live
                .as_ref()
                .map(|_| self.begin_in_flight_teardown());
            (sess.state.header.clone(), teardown_guard)
        };

        if let Some(live) = disconnect_live {
            Self::finish_teardown_handles(vec![live], teardown_guard).await;
        }

        self.emit_ack(corr_id, Some("session_updated".to_string()), Some(header));
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    pub(super) async fn handle_session_delete(&self, corr_id: String, req: SessionIdRequest) {
        // Remove session AND drain approvals atomically under the canonical `sessions -> approvals`
        // lock order so no newly recreated session with the same ID can have its approval cancelled.
        let (removed, teardown_guard, drained_approvals) = {
            let mut map = self.inner.sessions.lock().await;
            let removed = map.remove(&req.session_id);
            let teardown_guard = removed
                .as_ref()
                .is_some_and(|s| s.live.is_some() || !s.live_branches.is_empty())
                .then(|| self.begin_in_flight_teardown());
            let drained = self
                .drain_pending_approvals_under_sessions_lock(&req.session_id)
                .await;
            (removed, teardown_guard, drained)
        };
        if !drained_approvals.is_empty() {
            self.finish_cancelled_approvals(drained_approvals).await;
        }
        self.cancel_pending_hooks_for_session(&req.session_id).await;
        let mut child_completed = None;
        let mut to_close = Vec::new();
        if let Some(mut sess) = removed {
            let now = now_rfc3339();
            child_completed = self.take_child_completed_event(
                &mut sess,
                ChildCompletionStatus::Cancelled,
                Some("Session deleted."),
                &now,
            );
            if let Some(tx) = sess.active_compaction_cancel.take() {
                let _ = tx.send(CompactionInterrupt::Disconnected);
            }
            if let Some(tx) = sess.active_turn_cancel.take() {
                let _ = tx.send(TurnInterrupt::Disconnected);
            }
            if let Some(live) = sess.detach_live() {
                to_close.push(live);
            }
            for (_, branch_live) in sess.live_branches.drain() {
                to_close.push(branch_live);
            }
        }
        Self::finish_teardown_handles(to_close, teardown_guard).await;
        if let Some(ev) = child_completed {
            self.emit_and_deliver_child_completed(ev).await;
        }
        self.inner.transfers.cleanup_session(&req.session_id);
        self.emit_ack(corr_id, Some("session_deleted".to_string()), None);
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    pub(super) async fn handle_session_disconnect(
        &self,
        corr_id: String,
        req: SessionDisconnectRequest,
    ) {
        // Mutate session state, detach live handles (`active_conn_id = None`), AND drain pending
        // approvals atomically under `sessions -> approvals` so a follow-up turn starting after
        // disconnect can never have its newly registered approval cancelled by this teardown.
        let (to_close, teardown_guard, drained_approvals, child_completed) = {
            let mut map = self.inner.sessions.lock().await;
            let mut handles = Vec::new();
            let mut should_drain = false;
            let mut child_completed = None;
            if req.evict {
                if let Some(mut s) = map.remove(&req.session_id) {
                    should_drain = true;
                    let now = now_rfc3339();
                    child_completed = self.take_child_completed_event(
                        &mut s,
                        ChildCompletionStatus::Cancelled,
                        Some("Session disconnected."),
                        &now,
                    );
                    if let Some(tx) = s.active_compaction_cancel.take() {
                        let _ = tx.send(CompactionInterrupt::Disconnected);
                    }
                    if let Some(tx) = s.active_turn_cancel.take() {
                        let _ = tx.send(TurnInterrupt::Disconnected);
                    }
                    if let Some(live) = s.detach_live() {
                        handles.push(live);
                    }
                    for (_, branch_live) in s.live_branches.drain() {
                        handles.push(branch_live);
                    }
                }
            } else if let Some(sess) = map.get_mut(&req.session_id) {
                should_drain = true;
                if let Some(tx) = sess.active_compaction_cancel.take() {
                    let _ = tx.send(CompactionInterrupt::Disconnected);
                }
                if let Some(tx) = sess.active_turn_cancel.take() {
                    let _ = tx.send(TurnInterrupt::Disconnected);
                }
                let was_compacting = sess.compacting
                    || sess.active_compaction_gen.is_some()
                    || sess.state.usage.compaction_in_progress;
                let was_busy = matches!(
                    sess.state.header.status,
                    SessionStatus::Running
                        | SessionStatus::Connecting
                        | SessionStatus::NeedsPermission
                );
                // Invalidate any in-flight foreground/detached turn generation so a late
                // transport error from closing `live` cannot clobber the settled `Idle` state.
                sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
                sess.cancel_before_turn_start = false;
                sess.state.header.is_connected = false;
                sess.state.header.has_pending_permission = false;
                sess.state.header.has_pending_question = false;
                sess.state.acp_session_id = None;
                sess.live_synced_up_to_entry_id = None;
                sess.pending_compaction = None;
                sess.compacting = false;
                sess.compaction_started = false;
                sess.compaction_interrupted = None;
                sess.active_compaction_gen = None;
                sess.compaction_summary_buf.clear();
                sess.compaction_tokens_before = None;
                sess.state.usage.compaction_in_progress = false;
                let had_live_tps = sess.state.usage.live_tps.take().is_some();
                sess.telemetry.reset();
                sess.foreground_yield_tx = None;
                sess.detached_bg_wait_gen = None;
                sess.native_auto_compact_env_injected = false;
                sess.mid_turn_auto_compact_streak = 0;
                let steer_was_active =
                    sess.steer_phase != SteerPhase::Idle || !sess.steer_buffer.is_empty();
                if steer_was_active {
                    sess.steer_buffer.clear();
                    sess.steer_phase = SteerPhase::Idle;
                }
                let now = now_rfc3339();
                child_completed = self.take_child_completed_event(
                    sess,
                    ChildCompletionStatus::Cancelled,
                    Some("Session disconnected."),
                    &now,
                );
                let touch_updated_at = sess.state.should_touch_activity_timestamp();
                let mut ops = sess
                    .state
                    .finalize_all_open_entries(&now, crate::acp::ToolCallStatus::Failed);
                let _ = sess.semantic.on_agent_disconnected();
                if sess.semantic.take_background_dirty() {
                    ops.push(sess.background_tasks_replace_op());
                }
                if was_busy || was_compacting {
                    sess.state.header.status = SessionStatus::Idle;
                    sess.state.header.activity_state = AgentActivityState::Idle;
                    if touch_updated_at {
                        sess.state.header.updated_at = Some(now);
                    }
                    ops.push(TranscriptDeltaOp::StatusUpdate {
                        status: SessionStatus::Idle,
                        activity_state: AgentActivityState::Idle,
                        detail: Some("Session disconnected.".to_string()),
                        last_stop_reason: None,
                    });
                }
                if was_compacting || had_live_tps {
                    ops.push(TranscriptDeltaOp::UsageUpdate {
                        usage: sess.state.usage.clone(),
                    });
                }
                if steer_was_active {
                    ops.push(sess.steer_state_update_op());
                }
                if (was_busy || was_compacting)
                    && !sess.queued_prompts.is_empty()
                    && !sess.is_queue_paused
                {
                    sess.is_queue_paused = true;
                    sess.queue_pause_reason = Some("cancelled".to_string());
                    ops.push(sess.queue_replace_op());
                }
                if !ops.is_empty() {
                    self.push_ops_and_maybe_flush(sess, ops);
                    if let Some(batch) =
                        sess.coalescer.flush(&req.session_id, sess.state.next_seq())
                    {
                        sess.delta_ring.push(batch.clone());
                        self.emit_delta(batch);
                    }
                } else {
                    sess.coalescer.clear();
                }
                sess.delta_ring.clear();
                if let Some(live) = sess.detach_live() {
                    handles.push(live);
                }
                for (_, branch_live) in sess.live_branches.drain() {
                    handles.push(branch_live);
                }
                sess.active_branch_turns.clear();
                sess.pending_branch_disposals.clear();
                sess.cancelled_branches.clear();
            }
            let drained = if should_drain {
                self.drain_pending_approvals_under_sessions_lock(&req.session_id)
                    .await
            } else {
                Vec::new()
            };
            let teardown_guard = (!handles.is_empty()).then(|| self.begin_in_flight_teardown());
            (handles, teardown_guard, drained, child_completed)
        };
        if !drained_approvals.is_empty() {
            self.finish_cancelled_approvals(drained_approvals).await;
        }
        self.cancel_pending_hooks_for_session(&req.session_id).await;
        Self::finish_teardown_handles(to_close, teardown_guard).await;
        if let Some(ev) = child_completed {
            self.emit_and_deliver_child_completed(ev).await;
        }
        self.emit_ack(corr_id, Some("session_disconnected".to_string()), None);
    }

    pub(super) async fn handle_session_fork(&self, corr_id: String, req: SessionForkRequest) {
        let (ws, proj, default_agent, source_summary, inherited_mcp, inherited_sp, inherited_env) = {
            let map = self.inner.sessions.lock().await;
            match map.get(&req.source_session_id) {
                Some(src) => (
                    src.state.header.workspace_path.clone(),
                    src.state.header.project_id.clone(),
                    src.state.header.agent_id.clone(),
                    build_handoff_summary(
                        &src.state.entries,
                        false,
                        &self.inner.config.host_policy,
                    ),
                    src.mcp_servers.clone(),
                    src.system_prompt.clone(),
                    src.env_overrides.clone(),
                ),
                None => {
                    self.emit_error(
                        corr_id,
                        "session_not_found",
                        format!("source session \"{}\" not found", req.source_session_id),
                    );
                    return;
                }
            }
        };

        let new_id = req
            .session_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("sess_{}", Uuid::new_v4().simple()));
        let agent_id = req
            .agent_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(default_agent);
        let title = req
            .title
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "Forked Session".to_string());
        let now = now_rfc3339();
        let mut state = SessionState::new(
            new_id.clone(),
            Some(self.inner.config.node_id.clone()),
            req.project_id.or(proj),
            req.workspace_path.unwrap_or(ws),
            agent_id,
            title,
            &now,
        );
        state.header.parent_session_id = Some(req.source_session_id);
        let header = state.header.clone();

        let mut managed = ManagedSession::new(
            state,
            self.inner.config.coalesce_window_ms,
            if req.mcp_servers.is_empty() {
                inherited_mcp
            } else {
                req.mcp_servers
            },
            req.system_prompt.or(inherited_sp),
            if req.env_overrides.is_empty() {
                inherited_env
            } else {
                req.env_overrides
            },
            false,
        );
        managed.pending_handoff_context = req.handoff_summary.or(source_summary);

        self.inner.sessions.lock().await.insert(new_id, managed);
        self.emit_ack(corr_id, Some("session_forked".to_string()), Some(header));
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    pub(super) async fn handle_session_switch_provider(
        &self,
        corr_id: String,
        req: SessionSwitchProviderRequest,
    ) {
        let cached_target_agent = {
            let agents = self.inner.agents.lock().await;
            agents.iter().find(|a| a.id == req.target_agent_id).cloned()
        };
        let target_manifest = self.find_manifest(&req.target_agent_id).await;
        let target_manifest_bg_tools = target_manifest
            .as_ref()
            .map(|m| m.extensions.background_tool_names.clone())
            .unwrap_or_default();
        let target_slots = target_manifest
            .as_ref()
            .map(|m| m.config_slots.clone())
            .unwrap_or_default();
        let (header, old_live, teardown_guard, superseded_child) = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            if sess.compacting
                || matches!(
                    sess.state.header.status,
                    SessionStatus::Running
                        | SessionStatus::Connecting
                        | SessionStatus::NeedsPermission
                )
            {
                drop(map);
                self.emit_error(
                    corr_id,
                    "session_busy",
                    "cannot switch provider while a turn or compaction is running".to_string(),
                );
                return;
            }
            let from_agent_id = sess.state.header.agent_id.clone();
            if from_agent_id == req.target_agent_id {
                let h = sess.state.header.clone();
                drop(map);
                self.emit_ack(corr_id, Some("provider_unchanged".to_string()), Some(h));
                return;
            }
            let superseded_child = if sess.detached_bg_wait_gen.is_some() {
                self.take_child_completed_event(
                    sess,
                    ChildCompletionStatus::Cancelled,
                    Some("Provider switch superseded detached background work."),
                    &now_rfc3339(),
                )
            } else {
                None
            };
            let old_live = sess.detach_live();
            sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
            sess.detached_bg_wait_gen = None;
            sess.foreground_yield_tx = None;
            sess.cancel_before_turn_start = false;
            if let Some(tx) = sess.active_turn_cancel.take() {
                let _ = tx.send(TurnInterrupt::Disconnected);
            }
            sess.deferred_config_updates.clear();
            let _ = sess.semantic.on_agent_disconnected();
            let bg_dirty = sess.semantic.take_background_dirty();
            sess.semantic
                .set_background_tool_names(target_manifest_bg_tools);
            let current_epoch = sess.state.mainline_epoch;
            let target_affinity = sess
                .provider_affinities
                .get(&req.target_agent_id)
                .filter(|a| !a.invalidated && a.mainline_epoch == current_epoch)
                .cloned();
            sess.state.acp_session_id = target_affinity.as_ref().map(|a| a.acp_session_id.clone());
            sess.state.header.is_cold_restored = target_affinity.is_some();
            sess.state.header.agent_id = req.target_agent_id.clone();

            // Clear previous provider's model/config/tier state so returning to
            // a provider whose session/resume omits `configOptions` never leaks
            // the prior provider's model label (e.g. "Codex · Gemini 4 Neon").
            sess.state.config_options.clear();
            sess.state.header.current_model_id = None;
            sess.state.header.current_model_label = None;
            sess.state.header.current_thought_level_label = None;
            sess.state.header.current_mode_id = None;
            sess.state.header.active_tier_label = None;
            sess.preferred_model_id = None;
            sess.preferred_thought_level = None;

            if let Some(agent) = &cached_target_agent {
                if !agent.config_options.is_empty() {
                    sess.state.config_options = agent.config_options.clone();
                    sess.state
                        .refresh_header_config_fields_with_slots(&target_slots);
                }
                if agent.tier_label.is_some() {
                    sess.state.header.active_tier_label = agent.tier_label.clone();
                }
            }
            if sess.state.header.current_model_label.is_none() {
                sess.state.header.current_model_label = req
                    .target_model_label
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
            }
            if sess.bypass_permissions {
                sess.state.header.current_mode_id = Some(
                    self.inner
                        .config
                        .host_policy
                        .bypass_permissions_mode_id
                        .clone(),
                );
            }
            if let Some(mcp) = req.mcp_servers {
                sess.mcp_servers = mcp;
            }
            if let Some(sp) = req.system_prompt {
                sess.system_prompt = if sp.is_null() { None } else { Some(sp) };
            }
            if let Some(env_ov) = req.env_overrides {
                sess.env_overrides = env_ov;
            }
            let prev_usage = sess.state.usage.clone();
            sess.upstream_effective_compact_limit = None;
            sess.last_auto_compacted_context_used = None;
            sess.auto_compact_halted = false;
            sess.state.usage.context_usage_pending_refresh = false;
            if let Some(policy) = req.compaction_policy {
                sess.compaction_policy = policy;
            }
            sess.state.usage.effective_compact_limit = sess
                .compaction_policy
                .resolve_effective_limit(sess.state.usage.context_size);
            let usage_changed = sess.state.usage != prev_usage;

            let now = now_rfc3339();
            let detached_entry_ops = if old_live.is_some() {
                sess.state
                    .finalize_all_open_entries(&now, crate::acp::ToolCallStatus::Failed)
            } else {
                Vec::new()
            };
            let pending_origin = match sess.state.entries.last() {
                Some(TranscriptEntry::ProviderHandoff {
                    id, from_agent_id, ..
                }) => Some((id.clone(), from_agent_id.clone())),
                _ => None,
            };

            if let Some((pending_id, orig_from)) = pending_origin {
                if orig_from == req.target_agent_id {
                    // Reverting back to origin provider before any turn was sent: drop pending banner.
                    sess.state.entries.pop();
                    let mut participants: Vec<String> = Vec::new();
                    for entry in &sess.state.entries {
                        let aid = match entry {
                            TranscriptEntry::AssistantMessage { agent_id, .. }
                            | TranscriptEntry::Thought { agent_id, .. }
                            | TranscriptEntry::ToolCall { agent_id, .. } => agent_id.as_deref(),
                            TranscriptEntry::ProviderHandoff { to_agent_id, .. } => {
                                Some(to_agent_id.as_str())
                            }
                            _ => None,
                        };
                        if let Some(id) = aid {
                            if !participants.iter().any(|p| p == id) {
                                participants.push(id.to_string());
                            }
                        }
                    }
                    if !participants.iter().any(|p| p == &req.target_agent_id) {
                        participants.push(req.target_agent_id.clone());
                    }
                    sess.state.header.participating_agent_ids = participants;
                    sess.state.refresh_branch_header_fields();
                    sess.state.seq = sess.state.seq.saturating_add(1);
                    let snap = build_session_snapshot(sess, Vec::new());
                    let mut env = Envelope::new(
                        new_msg_id(),
                        "session.snapshot",
                        now_rfc3339(),
                        serde_json::to_value(snap).unwrap_or_else(|_| json!({})),
                    );
                    env.node_id = Some(self.inner.config.node_id.clone());
                    // Emit inside the `sessions` lock so no subsequent `session.delta(seq+1)` can
                    // overtake this `session.snapshot(seq)` on the broadcast channel.
                    self.emit(env);
                } else {
                    // Switching A -> B -> C before sending a turn: update pending handoff in place.
                    if !sess
                        .state
                        .header
                        .participating_agent_ids
                        .contains(&req.target_agent_id)
                    {
                        sess.state
                            .header
                            .participating_agent_ids
                            .push(req.target_agent_id.clone());
                    }
                    let updated_entry = TranscriptEntry::ProviderHandoff {
                        id: pending_id,
                        timestamp: now.clone(),
                        from_agent_id: orig_from,
                        to_agent_id: req.target_agent_id.clone(),
                        to_agent_name: req
                            .target_agent_name
                            .unwrap_or_else(|| req.target_agent_id.clone()),
                        to_model_label: req.target_model_label,
                        summary_note: req.summary_note,
                        branch_id: None,
                        detached: false,
                        detached_at_epoch: None,
                    };
                    let mut ops = detached_entry_ops;
                    ops.extend(sess.state.append_or_upsert_entry(updated_entry, true, &now));
                    ops.push(TranscriptDeltaOp::ConfigOptionsReplace {
                        config_options: sess.state.config_options.clone(),
                    });
                    if usage_changed {
                        ops.push(TranscriptDeltaOp::UsageUpdate {
                            usage: sess.state.usage.clone(),
                        });
                    }
                    if bg_dirty {
                        ops.push(sess.background_tasks_replace_op());
                    }
                    ops.push(sess.affinities_replace_op());
                    self.push_ops_and_maybe_flush(sess, ops);
                }
            } else {
                if !sess
                    .state
                    .header
                    .participating_agent_ids
                    .contains(&req.target_agent_id)
                {
                    sess.state
                        .header
                        .participating_agent_ids
                        .push(req.target_agent_id.clone());
                }
                let entry_id = sess.state.next_entry_id("handoff");
                let handoff_entry = TranscriptEntry::ProviderHandoff {
                    id: entry_id,
                    timestamp: now.clone(),
                    from_agent_id,
                    to_agent_id: req.target_agent_id.clone(),
                    to_agent_name: req
                        .target_agent_name
                        .unwrap_or_else(|| req.target_agent_id.clone()),
                    to_model_label: req.target_model_label,
                    summary_note: req.summary_note,
                    branch_id: None,
                    detached: false,
                    detached_at_epoch: None,
                };
                let mut ops = detached_entry_ops;
                ops.extend(
                    sess.state
                        .append_or_upsert_entry(handoff_entry, false, &now),
                );
                ops.push(TranscriptDeltaOp::ConfigOptionsReplace {
                    config_options: sess.state.config_options.clone(),
                });
                if usage_changed {
                    ops.push(TranscriptDeltaOp::UsageUpdate {
                        usage: sess.state.usage.clone(),
                    });
                }
                if bg_dirty {
                    ops.push(sess.background_tasks_replace_op());
                }
                ops.push(sess.affinities_replace_op());
                self.push_ops_and_maybe_flush(sess, ops);
            }
            let teardown_guard = old_live.as_ref().map(|_| self.begin_in_flight_teardown());
            (
                sess.state.header.clone(),
                old_live,
                teardown_guard,
                superseded_child,
            )
        };

        if let Some(child_ev) = superseded_child {
            self.emit_and_deliver_child_completed(child_ev).await;
        }

        if let Some(live) = old_live {
            Self::finish_teardown_handles(vec![live], teardown_guard).await;
        }

        self.emit_ack(corr_id, Some("provider_switched".to_string()), Some(header));
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    pub(super) async fn handle_session_goal_control(
        &self,
        corr_id: String,
        req: SessionGoalControlRequest,
    ) {
        let (client_opt, acp_sid_opt, agent_id) = {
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
            )
        };

        if let (Some(client), Some(acp_sid)) = (client_opt, acp_sid_opt) {
            let manifest = self.find_manifest(&agent_id).await;
            let methods = manifest
                .as_ref()
                .map(crate::provider::ProviderManifest::goal_control_methods)
                .unwrap_or_default();
            let rpc_timeout = self.inner.config.runtime.timeouts.control_rpc;
            let goal_res = match tokio::time::timeout(
                rpc_timeout,
                client.control_goal_with_methods(
                    &acp_sid,
                    req.action.as_str(),
                    req.objective.as_deref(),
                    req.token_budget,
                    &methods,
                ),
            )
            .await
            {
                Ok(r) => r,
                Err(_) => Err(AcpdError::Timeout(
                    "session goal control RPC timed out".to_string(),
                )),
            };
            match goal_res {
                Ok(res) => {
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(&req.session_id) {
                        if let Some(snap) = res.snapshot {
                            sess.state.goal = Some(snap.clone());
                            self.push_ops_and_maybe_flush(
                                sess,
                                vec![TranscriptDeltaOp::GoalUpdate { goal: Some(snap) }],
                            );
                        } else if req.action == GoalControlAction::Clear {
                            sess.state.goal = None;
                            self.push_ops_and_maybe_flush(
                                sess,
                                vec![TranscriptDeltaOp::GoalUpdate { goal: None }],
                            );
                        }
                    }
                    self.emit_ack(corr_id, Some("goal_updated".to_string()), None);
                }
                Err(err) => self.emit_error(corr_id, "goal_control_failed", err.to_string()),
            }
        } else {
            // Cold session: allow clearing goal locally cleanly.
            if req.action == GoalControlAction::Clear {
                let mut map = self.inner.sessions.lock().await;
                if let Some(sess) = map.get_mut(&req.session_id) {
                    sess.state.goal = None;
                    self.push_ops_and_maybe_flush(
                        sess,
                        vec![TranscriptDeltaOp::GoalUpdate { goal: None }],
                    );
                }
                self.emit_ack(corr_id, Some("goal_cleared".to_string()), None);
            } else {
                self.emit_error(
                    corr_id,
                    "session_not_connected",
                    "session must be connected to control autonomous goals".to_string(),
                );
            }
        }
    }

    pub(super) async fn handle_session_entry_append(
        &self,
        corr_id: String,
        req: SessionEntryAppendRequest,
    ) {
        let now = now_rfc3339();
        let entry_id = entry_id_of(&req.entry).to_string();
        let mut map = self.inner.sessions.lock().await;
        let Some(sess) = map.get_mut(&req.session_id) else {
            self.emit_error(
                corr_id,
                "session_not_found",
                format!("session \"{}\" not found", req.session_id),
            );
            return;
        };
        let ops = sess
            .state
            .append_or_upsert_entry(req.entry, req.upsert, &now);
        self.push_ops_and_maybe_flush(sess, ops);
        drop(map);

        let mut extra = BTreeMap::new();
        extra.insert("sessionId".to_string(), json!(req.session_id));
        extra.insert("entryId".to_string(), json!(entry_id));
        self.emit_ack_extra(corr_id, Some("entry_appended".to_string()), None, extra);
    }

    pub(super) async fn handle_session_diffs_read(
        &self,
        corr_id: String,
        req: SessionDiffsReadRequest,
    ) {
        let diffs = {
            let map = self.inner.sessions.lock().await;
            let Some(sess) = map.get(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            sess.state.collect_diffs(req.path.as_deref())
        };
        let result = SessionDiffsResult {
            session_id: req.session_id,
            diffs,
        };
        let mut reply = Envelope::new(
            new_msg_id(),
            "session.diffs.result",
            now_rfc3339(),
            serde_json::to_value(result).unwrap_or_else(|_| json!({})),
        );
        reply.node_id = Some(self.inner.config.node_id.clone());
        reply.correlation_id = Some(corr_id);
        self.emit(reply);
    }

    pub(super) async fn handle_session_search_in_memory(
        &self,
        corr_id: String,
        req: SessionSearchRequest,
    ) {
        let query_lower = req.query.trim().to_lowercase();
        let filter_branch = req
            .branch_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let mut hits = Vec::new();
        if !query_lower.is_empty() {
            let map = self.inner.sessions.lock().await;
            'outer: for (sid, sess) in map.iter() {
                for entry in &sess.state.entries {
                    if !req.include_detached && entry_is_detached(entry) {
                        continue;
                    }
                    let entry_bid = crate::reducer::entry_branch_id(entry);
                    let in_scope = match req.scope {
                        crate::hub::SessionSearchScope::Mainline => entry_bid.is_none(),
                        crate::hub::SessionSearchScope::Branch => match filter_branch {
                            Some(target) => entry_bid == Some(target),
                            None => entry_bid.is_some(),
                        },
                        crate::hub::SessionSearchScope::AllActive => match filter_branch {
                            Some(target) => entry_bid == Some(target),
                            None => true,
                        },
                    };
                    if !in_scope {
                        continue;
                    }
                    let body = entry_searchable_text(entry);
                    if let Some(pos) = body.to_lowercase().find(&query_lower) {
                        let start = body
                            .char_indices()
                            .map(|(i, _)| i)
                            .rfind(|&i| i <= pos.saturating_sub(32))
                            .unwrap_or(0);
                        let snippet = truncate_chars(&body[start..], 160);
                        hits.push(SessionSearchHit {
                            session_id: sid.clone(),
                            entry_id: entry_id_of(entry).to_string(),
                            snippet,
                        });
                        if hits.len() >= req.limit {
                            break 'outer;
                        }
                    }
                }
            }
        }
        let result = SessionSearchResult {
            query: req.query,
            hits,
        };
        let mut reply = Envelope::new(
            new_msg_id(),
            "session.search.result",
            now_rfc3339(),
            serde_json::to_value(result).unwrap_or_else(|_| json!({})),
        );
        reply.node_id = Some(self.inner.config.node_id.clone());
        reply.correlation_id = Some(corr_id);
        self.emit(reply);
    }

    pub(super) async fn handle_session_subscribe(
        &self,
        corr_id: String,
        req: SessionSubscribeRequest,
    ) {
        enum SubReply {
            UpToDate {
                seq: u64,
                pending: Vec<ApprovalRequestedEvent>,
            },
            Replay {
                deltas: Vec<crate::hub::SessionDelta>,
                pending: Vec<ApprovalRequestedEvent>,
            },
            SnapshotEmitted,
        }

        let reply = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            sess.subscribers = sess.subscribers.saturating_add(1);
            sess.touch_activity();

            let emit_snapshot_locked =
                |sess: &ManagedSession, pending: Vec<ApprovalRequestedEvent>| {
                    let snapshot = build_session_snapshot(sess, pending);
                    let mut env = Envelope::new(
                        new_msg_id(),
                        "session.snapshot",
                        now_rfc3339(),
                        serde_json::to_value(snapshot).unwrap_or_else(|_| json!({})),
                    );
                    env.node_id = Some(self.inner.config.node_id.clone());
                    env.correlation_id = Some(corr_id.clone());
                    // Emit while holding the `sessions` lock so no concurrent `session.delta(seq+1)`
                    // can enqueue ahead of this `session.snapshot(seq)` on the broadcast channel.
                    self.emit(env);
                    SubReply::SnapshotEmitted
                };

            if let Some(from_seq) = req.from_seq {
                match sess.delta_ring.replay_since(from_seq) {
                    ReplayDecision::UpToDate if from_seq == sess.state.seq => {
                        let pending = self.pending_approvals_for(&req.session_id).await;
                        SubReply::UpToDate {
                            seq: sess.state.seq,
                            pending,
                        }
                    }
                    ReplayDecision::Deltas(missed) => {
                        let pending = self.pending_approvals_for(&req.session_id).await;
                        SubReply::Replay {
                            deltas: missed,
                            pending,
                        }
                    }
                    ReplayDecision::UpToDate | ReplayDecision::NeedSnapshot => {
                        let pending = self.pending_approvals_for(&req.session_id).await;
                        emit_snapshot_locked(sess, pending)
                    }
                }
            } else {
                let pending = self.pending_approvals_for(&req.session_id).await;
                emit_snapshot_locked(sess, pending)
            }
        };

        match reply {
            SubReply::UpToDate { seq, pending } => {
                let mut extra = BTreeMap::new();
                extra.insert("sessionId".to_string(), json!(req.session_id));
                extra.insert("seq".to_string(), json!(seq));
                self.emit_ack_extra(corr_id, Some("up_to_date".to_string()), None, extra);
                for event in pending {
                    self.emit_approval_requested(&event);
                }
            }
            SubReply::Replay { deltas, pending } => {
                let mut extra = BTreeMap::new();
                extra.insert("sessionId".to_string(), json!(req.session_id));
                extra.insert("count".to_string(), json!(deltas.len()));
                self.emit_ack_extra(corr_id, Some("replayed".to_string()), None, extra);
                for delta in deltas {
                    self.emit_delta(delta);
                }
                for event in pending {
                    self.emit_approval_requested(&event);
                }
            }
            SubReply::SnapshotEmitted => {}
        }
    }

    pub(super) async fn handle_session_config_set(
        &self,
        corr_id: String,
        req: SessionConfigSetRequest,
    ) {
        let agent_id = {
            let map = self.inner.sessions.lock().await;
            let Some(sess) = map.get(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            sess.state.header.agent_id.clone()
        };
        let config_slots = self
            .find_manifest(&agent_id)
            .await
            .map(|m| m.config_slots)
            .unwrap_or_default();

        // Intercept the host's configured bypass-permissions virtual mode cleanly.
        let bypass_mode_id = self
            .inner
            .config
            .host_policy
            .bypass_permissions_mode_id
            .as_str();
        let is_mode_id = config_slots.matches_id(&req.config_id, AgentConfigSlot::Mode);
        if is_mode_id && req.value == bypass_mode_id {
            let header = {
                let mut map = self.inner.sessions.lock().await;
                let Some(sess) = map.get_mut(&req.session_id) else {
                    self.emit_error(
                        corr_id,
                        "session_not_found",
                        format!("session \"{}\" not found", req.session_id),
                    );
                    return;
                };
                sess.bypass_permissions = true;
                sess.touch_activity();
                sess.preferred_mode_id = Some(bypass_mode_id.to_string());
                sess.state.header.current_mode_id = Some(bypass_mode_id.to_string());
                for opt in &mut sess.state.config_options {
                    if config_slots.matches_option(opt, AgentConfigSlot::Mode) {
                        opt.current_value = bypass_mode_id.to_string();
                    }
                }
                let ops = vec![TranscriptDeltaOp::ConfigOptionsReplace {
                    config_options: sess.state.config_options.clone(),
                }];
                self.push_ops_and_maybe_flush(sess, ops);
                sess.state.header.clone()
            };
            self.emit_ack(corr_id, Some("config_updated".to_string()), Some(header));
            self.emit(self.build_incremental_inventory_envelope().await);
            return;
        }

        let (live_client, acp_sid, is_busy) = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            if is_mode_id {
                sess.bypass_permissions = false;
            }
            sess.touch_activity();
            let busy = sess.compacting
                || matches!(
                    sess.state.header.status,
                    SessionStatus::Running
                        | SessionStatus::Connecting
                        | SessionStatus::NeedsPermission
                );
            if busy {
                // Defer live ACP `session/set_config_option` until the turn boundary (ADR-0002)
                // while immediately updating staged session config for UI & upcoming queued prompts.
                sess.deferred_config_updates
                    .insert(req.config_id.clone(), req.value.clone());
            } else {
                sess.deferred_config_updates.remove(&req.config_id);
            }
            (
                sess.live.as_ref().map(|l| l.client.clone()),
                sess.state.acp_session_id.clone(),
                busy,
            )
        };

        if !is_busy {
            if let (Some(client), Some(acp_sid)) = (live_client, acp_sid) {
                let rpc_timeout = self.inner.config.runtime.timeouts.control_rpc;
                let set_res = match tokio::time::timeout(
                    rpc_timeout,
                    client.set_config_option(&acp_sid, &req.config_id, &req.value),
                )
                .await
                {
                    Ok(r) => r,
                    Err(_) => Err(AcpdError::Timeout(format!(
                        "session/set_config_option timed out for \"{}\"",
                        req.config_id
                    ))),
                };
                match set_res {
                    Ok(res) => {
                        let mut map = self.inner.sessions.lock().await;
                        if let Some(sess) = map.get_mut(&req.session_id) {
                            let now = now_rfc3339();
                            let ops = sess.state.apply_update_with_slots(
                                &crate::acp::ParsedSessionUpdate::ConfigOptionUpdate {
                                    config_options: res.config_options,
                                },
                                &config_slots,
                                &now,
                            );
                            self.push_ops_and_maybe_flush(sess, ops);
                            let header = sess.state.header.clone();
                            drop(map);
                            self.emit_ack(
                                corr_id,
                                Some("config_updated".to_string()),
                                Some(header),
                            );
                            self.emit(self.build_incremental_inventory_envelope().await);
                            return;
                        }
                    }
                    Err(err) if err.is_method_not_found() => {
                        let legacy =
                            if config_slots.matches_id(&req.config_id, AgentConfigSlot::Model) {
                                match tokio::time::timeout(
                                    rpc_timeout,
                                    client.set_model(&acp_sid, &req.value),
                                )
                                .await
                                {
                                    Ok(r) => r,
                                    Err(_) => Err(AcpdError::Timeout(
                                        "session/set_model timed out".to_string(),
                                    )),
                                }
                            } else if is_mode_id {
                                match tokio::time::timeout(
                                    rpc_timeout,
                                    client.set_mode(&acp_sid, &req.value),
                                )
                                .await
                                {
                                    Ok(r) => r,
                                    Err(_) => Err(AcpdError::Timeout(
                                        "session/set_mode timed out".to_string(),
                                    )),
                                }
                            } else {
                                Err(err)
                            };
                        if let Err(lerr) = legacy {
                            self.emit_error(corr_id, "config_update_failed", lerr.to_string());
                            return;
                        }
                    }
                    Err(err) => {
                        self.emit_error(corr_id, "config_update_failed", err.to_string());
                        return;
                    }
                }
            }
        }

        // Update local config choice cleanly (cold session or legacy set_model/set_mode).
        let mut map = self.inner.sessions.lock().await;
        if let Some(sess) = map.get_mut(&req.session_id) {
            let mut matched_slot: Option<AgentConfigSlot> = None;
            for opt in &mut sess.state.config_options {
                if opt.id == req.config_id {
                    opt.current_value = req.value.clone();
                    if config_slots.matches_option(opt, AgentConfigSlot::Model) {
                        matched_slot = Some(AgentConfigSlot::Model);
                    } else if config_slots.matches_option(opt, AgentConfigSlot::ThoughtLevel) {
                        matched_slot = Some(AgentConfigSlot::ThoughtLevel);
                    } else if config_slots.matches_option(opt, AgentConfigSlot::Mode) {
                        matched_slot = Some(AgentConfigSlot::Mode);
                    }
                }
            }
            if matched_slot == Some(AgentConfigSlot::Model)
                || config_slots.matches_id(&req.config_id, AgentConfigSlot::Model)
            {
                sess.preferred_model_id = Some(req.value.clone());
                sess.state.header.current_model_id = Some(req.value.clone());
            } else if matched_slot == Some(AgentConfigSlot::ThoughtLevel)
                || config_slots.matches_id(&req.config_id, AgentConfigSlot::ThoughtLevel)
            {
                sess.preferred_thought_level = Some(req.value.clone());
            } else if matched_slot == Some(AgentConfigSlot::Mode) || is_mode_id {
                sess.preferred_mode_id = Some(req.value.clone());
                sess.state.header.current_mode_id = Some(req.value.clone());
            }
            sess.state
                .refresh_header_config_fields_with_slots(&config_slots);
            let ops = vec![TranscriptDeltaOp::ConfigOptionsReplace {
                config_options: sess.state.config_options.clone(),
            }];
            self.push_ops_and_maybe_flush(sess, ops);
            let header = sess.state.header.clone();
            drop(map);
            self.emit_ack(corr_id, Some("config_updated".to_string()), Some(header));
            self.emit(self.build_incremental_inventory_envelope().await);
        }
    }
}

pub(super) fn build_session_snapshot(
    sess: &ManagedSession,
    pending_approvals: Vec<ApprovalRequestedEvent>,
) -> SessionSnapshotEvent {
    SessionSnapshotEvent {
        header: sess.state.header.clone(),
        seq: sess.state.seq,
        entries: sess.state.entries.clone(),
        plan: sess.state.plan.clone(),
        usage: Some(sess.state.usage.clone()),
        goal: sess.state.goal.clone(),
        config_options: sess.state.config_options.clone(),
        available_commands: sess.state.available_commands.clone(),
        pending_approvals,
        acp_session_id: sess.state.acp_session_id.clone(),
        provider_affinities: sess.provider_affinities.clone(),
        mainline_epoch: sess.state.mainline_epoch,
        side_branches: sess.state.side_branches.clone(),
        branch_handles: sess.state.branch_handles.clone(),
        queued_prompts: sess.queue_records(),
        is_queue_paused: sess.is_queue_paused,
        queue_pause_reason: sess.queue_pause_reason.clone(),
        bypass_permissions: sess.bypass_permissions,
        steer_phase: sess.steer_phase,
        steer_buffer: sess.steer_buffer_records(),
        background_tasks: sess.semantic.background_tasks_snapshot(),
        subagents: sess.state.subagents.clone(),
    }
}

pub(super) fn build_handoff_summary(
    entries: &[TranscriptEntry],
    is_delta: bool,
    policy: &HostPolicy,
) -> Option<String> {
    build_handoff_summary_for_branch(entries, is_delta, None, policy)
}

pub(super) fn build_handoff_summary_for_branch(
    entries: &[TranscriptEntry],
    is_delta: bool,
    allowed_branch_id: Option<&str>,
    policy: &HostPolicy,
) -> Option<String> {
    if entries.is_empty() {
        return None;
    }

    // Collect dialogue turns separately so verbose tool calls / thoughts / handoff
    // dividers never evict actual User/Assistant conversation history.
    let mut dialogue: Vec<String> = Vec::new();
    let mut touched_files: Vec<String> = Vec::new();

    for entry in entries {
        if entry_is_detached(entry) || crate::reducer::entry_subagent_id(entry).is_some() {
            continue;
        }
        if let Some(bid) = entry_branch_id(entry) {
            if allowed_branch_id != Some(bid) {
                continue;
            }
        }
        match entry {
            TranscriptEntry::UserPrompt { text, .. } => {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    dialogue.push(format!("- User: {}", truncate_chars(trimmed, 800)));
                }
            }
            TranscriptEntry::AssistantMessage {
                text,
                agent_id,
                model_label,
                ..
            } => {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    let speaker = match (
                        agent_id.as_deref().filter(|s| !s.trim().is_empty()),
                        model_label.as_deref().filter(|s| !s.trim().is_empty()),
                    ) {
                        (Some(aid), Some(ml)) => format!("Assistant ({aid} / {ml})"),
                        (Some(aid), None) => format!("Assistant ({aid})"),
                        (None, Some(ml)) => format!("Assistant ({ml})"),
                        (None, None) => "Assistant".to_string(),
                    };
                    dialogue.push(format!("- {speaker}: {}", truncate_chars(trimmed, 1200)));
                }
            }
            TranscriptEntry::LocalShell {
                command,
                stdout,
                stderr,
                exit_code,
                shared_with_agent,
                ..
            } if *shared_with_agent => {
                let mut snippet = format!("- Local Shell (`{}`", truncate_chars(command, 160));
                if let Some(code) = exit_code {
                    snippet.push_str(&format!(", exit {code}"));
                }
                snippet.push(')');
                let out = if !stdout.trim().is_empty() {
                    stdout.trim()
                } else {
                    stderr.trim()
                };
                if !out.is_empty() {
                    snippet.push_str(&format!(": {}", truncate_chars(out, 240)));
                }
                dialogue.push(snippet);
            }
            TranscriptEntry::ChildCompletion {
                child_session_id,
                child_title,
                source_node_id,
                status,
                summary,
                error,
                ..
            } => {
                let status_label = match status {
                    ChildCompletionStatus::Completed => "completed",
                    ChildCompletionStatus::Failed => "failed",
                    ChildCompletionStatus::Cancelled => "cancelled",
                };
                let label = child_title
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|t| format!("{t} ({child_session_id})"))
                    .unwrap_or_else(|| child_session_id.clone());
                let detail = summary
                    .as_deref()
                    .or(error.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let line = match detail {
                    Some(d) => format!(
                        "- Child Completion ({label} on {source_node_id}, {status_label}): {}",
                        truncate_chars(d, 800)
                    ),
                    None => {
                        format!("- Child Completion ({label} on {source_node_id}, {status_label})")
                    }
                };
                dialogue.push(line);
            }
            TranscriptEntry::ToolCall {
                locations, content, ..
            } => {
                for loc in locations {
                    if !loc.path.trim().is_empty()
                        && !touched_files.iter().any(|p| p == &loc.path)
                        && touched_files.len() < 12
                    {
                        touched_files.push(loc.path.clone());
                    }
                }
                for item in content {
                    if let crate::acp::ToolCallContent::Diff { path, .. } = item {
                        if !path.trim().is_empty()
                            && !touched_files.iter().any(|p| p == path)
                            && touched_files.len() < 12
                        {
                            touched_files.push(path.clone());
                        }
                    }
                }
            }
            _ => {}
        }
    }

    if dialogue.is_empty() && touched_files.is_empty() {
        return None;
    }

    let kept_dialogue = if dialogue.len() > 20 {
        &dialogue[dialogue.len() - 20..]
    } else {
        &dialogue[..]
    };

    let mut sections = Vec::new();
    sections.push(policy.handoff_open_tag());
    if is_delta {
        sections.push("## Updates Since Your Last Turn (via Other Provider)".to_string());
        sections.push(
            "While you were paused in this same conversation thread, the user switched to other AI provider(s) and had the following turns. Treat them as part of this shared conversation:"
                .to_string(),
        );
    } else {
        sections.push("## Previous Conversation Summary".to_string());
        sections.push(
            "The user continued this same conversation thread from another AI provider/session. Treat the prior turns below as shared conversation context:"
                .to_string(),
        );
    }
    sections.extend(kept_dialogue.iter().cloned());
    if !touched_files.is_empty() {
        sections.push(String::new());
        sections.push("## Files Referenced / Modified".to_string());
        for path in &touched_files {
            sections.push(format!("- {path}"));
        }
    }
    sections.push(policy.handoff_close_tag());
    Some(sections.join("\n"))
}

/// Bounded slice of session transcript entries cloned for a single `session.entries.page`
/// response without cloning the full session history (`ADR 0007`).
#[derive(Debug, Clone)]
pub struct SessionEntriesWindow {
    /// Total number of transcript entries currently stored in the session.
    pub total_entry_count: u64,
    /// Zero-based global sequence index of `entries[0]`.
    pub base_seq: u64,
    /// Cloned entries covering `[base_seq .. base_seq + entries.len())`.
    pub entries: Vec<TranscriptEntry>,
}

impl AcpdEngine {
    /// Returns `true` if `session_id` currently exists in memory without cloning any entries.
    pub async fn session_exists(&self, session_id: &str) -> bool {
        let map = self.inner.sessions.lock().await;
        map.contains_key(session_id)
    }

    /// Registers a subscriber and updates activity timestamp for `session_id` when the transport
    /// boundary serves a same-connection `session.subscribe(fromSeq)` reply directly.
    pub async fn register_session_subscriber(&self, session_id: &str) -> bool {
        let mut map = self.inner.sessions.lock().await;
        let Some(sess) = map.get_mut(session_id) else {
            return false;
        };
        sess.subscribers = sess.subscribers.saturating_add(1);
        sess.touch_activity();
        true
    }

    /// Clones only the bounded window of transcript entries required to satisfy a single
    /// `session.entries.page` request (at most `max_entries` entries, or 1 entry when resuming
    /// a multi-page prose slice), avoiding full-session cloning (`ADR 0007`).
    pub async fn session_entries_page_window(
        &self,
        session_id: &str,
        before_cursor: Option<&crate::hub::CatalogPageCursor>,
        max_entries: u32,
    ) -> Option<Result<SessionEntriesWindow, crate::hub::CatalogErrorCode>> {
        let map = self.inner.sessions.lock().await;
        let sess = map.get(session_id)?;
        let entries = &sess.state.entries;
        let total = entries.len() as u64;
        let limit = max_entries.clamp(1, crate::catalog_pager::HARD_CATALOG_PAGE_MAX_ENTRIES);

        if let Some(cur) = before_cursor {
            match cur.text_end_byte {
                None => {
                    if cur.entry_seq > total {
                        return Some(Err(crate::hub::CatalogErrorCode::InvalidCursor));
                    }
                    let end = cur.entry_seq as usize;
                    let start = end.saturating_sub(limit as usize);
                    return Some(Ok(SessionEntriesWindow {
                        total_entry_count: total,
                        base_seq: start as u64,
                        entries: entries[start..end].to_vec(),
                    }));
                }
                Some(end_byte) => {
                    let Ok(idx) = usize::try_from(cur.entry_seq) else {
                        return Some(Err(crate::hub::CatalogErrorCode::InvalidCursor));
                    };
                    let Some(entry) = entries.get(idx) else {
                        return Some(Err(crate::hub::CatalogErrorCode::InvalidCursor));
                    };
                    let prose = match entry {
                        TranscriptEntry::UserPrompt { text, .. }
                        | TranscriptEntry::AssistantMessage { text, .. } => Some(text.as_str()),
                        TranscriptEntry::Compaction { summary, .. }
                        | TranscriptEntry::ChildCompletion { summary, .. } => summary.as_deref(),
                        _ => None,
                    };
                    let Some(prose) = prose else {
                        return Some(Err(crate::hub::CatalogErrorCode::InvalidCursor));
                    };
                    let Ok(end) = usize::try_from(end_byte) else {
                        return Some(Err(crate::hub::CatalogErrorCode::InvalidCursor));
                    };
                    if end == 0 || end > prose.len() || !prose.is_char_boundary(end) {
                        return Some(Err(crate::hub::CatalogErrorCode::InvalidCursor));
                    }
                    return Some(Ok(SessionEntriesWindow {
                        total_entry_count: total,
                        base_seq: idx as u64,
                        entries: vec![entry.clone()],
                    }));
                }
            }
        }

        let end = entries.len();
        let start = end.saturating_sub(limit as usize);
        Some(Ok(SessionEntriesWindow {
            total_entry_count: total,
            base_seq: start as u64,
            entries: entries[start..end].to_vec(),
        }))
    }

    /// Returns a cloned snapshot of all transcript entries and the session workspace path
    /// for wire pagination and on-demand detail/asset reads (`ADR 0007`).
    pub async fn session_entries_snapshot(
        &self,
        session_id: &str,
    ) -> Option<(Vec<TranscriptEntry>, String)> {
        let map = self.inner.sessions.lock().await;
        let sess = map.get(session_id)?;
        Some((
            sess.state.entries.clone(),
            sess.state.header.workspace_path.clone(),
        ))
    }

    /// Looks up a single transcript entry (or nested `landedTrace` entry) along with its
    /// zero-based sequence index for catalog delta projection and on-demand detail pulls.
    pub async fn session_entry_by_id(
        &self,
        session_id: &str,
        entry_id: &str,
        trace_entry_id: Option<&str>,
    ) -> Option<(TranscriptEntry, u64)> {
        let map = self.inner.sessions.lock().await;
        let sess = map.get(session_id)?;
        for (idx, entry) in sess.state.entries.iter().enumerate() {
            if entry_id_of(entry) != entry_id {
                continue;
            }
            if let Some(tid) = trace_entry_id {
                if let TranscriptEntry::AssistantMessage { landed_trace, .. } = entry {
                    for (t_idx, trace_item) in landed_trace.iter().enumerate() {
                        if entry_id_of(trace_item) == tid {
                            return Some((trace_item.clone(), t_idx as u64));
                        }
                    }
                }
                return None;
            }
            return Some((entry.clone(), idx as u64));
        }
        None
    }

    /// Returns all known workspace root directories (registered projects + session workspaces)
    /// used as the filesystem boundary for `node.file.stream.pull(kind="path")`.
    pub async fn allowed_workspace_roots(&self) -> Vec<std::path::PathBuf> {
        let mut roots = Vec::new();
        {
            let projects = self.inner.projects.lock().await;
            for p in projects.iter() {
                if !p.root_path.trim().is_empty() {
                    roots.push(std::path::PathBuf::from(&p.root_path));
                }
                for ws in &p.workspaces {
                    if !ws.path.trim().is_empty() {
                        roots.push(std::path::PathBuf::from(&ws.path));
                    }
                }
            }
        }
        {
            let sessions = self.inner.sessions.lock().await;
            for s in sessions.values() {
                if !s.state.header.workspace_path.trim().is_empty() {
                    roots.push(std::path::PathBuf::from(&s.state.header.workspace_path));
                }
            }
        }
        roots
    }
}

pub(super) fn sanitize_cold_restored_branches(state: &mut SessionState, now: &str) {
    let mut orphaned_running_branch_ids = Vec::new();
    for branch in &mut state.side_branches {
        if branch.turn_status == Some(crate::hub::BranchTurnStatus::Running) {
            orphaned_running_branch_ids.push(branch.branch_id.clone());
            branch.turn_status = Some(crate::hub::BranchTurnStatus::Idle);
        }
    }
    for bid in &orphaned_running_branch_ids {
        let _ = state.finalize_branch_open_entries(bid, now, crate::acp::ToolCallStatus::Failed);
    }
}

pub(super) fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        let mut out: String = s.chars().take(max_chars).collect();
        out.push_str("...");
        out
    }
}

#[cfg(test)]
mod hydrate_sanitize_tests {
    use super::*;
    use crate::hub::{BranchTurnStatus, SideBranchRecord, SideBranchStatus};

    #[test]
    fn sanitize_cold_restored_branches_resets_orphaned_running_turns() {
        let mut state = SessionState::new(
            "s-hydrate".to_string(),
            None,
            None,
            "/tmp/repo".to_string(),
            "codex".to_string(),
            "Hydrate Test".to_string(),
            "2026-12-17T00:00:00Z",
        );
        state.side_branches.push(SideBranchRecord {
            branch_id: "br_orphan".to_string(),
            anchor_entry_id: "u1".to_string(),
            agent_profile_id: "custom-deepseek".to_string(),
            status: SideBranchStatus::Active,
            mainline_epoch: 0,
            title: Some("Orphaned".to_string()),
            worktree_path: None,
            summary_entry_id: None,
            merge_group_id: None,
            detached_at_epoch: None,
            pinned: false,
            tags: Vec::new(),
            return_policy: None,
            landed_by: None,
            turn_status: Some(BranchTurnStatus::Running),
            suppressed_questions_count: 0,
            has_unlanded_updates: false,
            created_at: "2026-12-17T00:00:00Z".to_string(),
            updated_at: None,
        });
        state.entries.push(TranscriptEntry::AssistantMessage {
            id: "br_msg_1".to_string(),
            timestamp: "2026-12-17T00:00:01Z".to_string(),
            text: "partial".to_string(),
            is_streaming: true,
            message_id: None,
            agent_id: Some("custom-deepseek".to_string()),
            model_id: None,
            model_label: None,
            turn_usage: None,
            turn_duration_ms: None,
            summary_of_branch_id: None,
            landed_by: None,
            merge_group_id: None,
            landed_trace: Vec::new(),
            branch_id: Some("br_orphan".to_string()),
            subagent_id: None,
            detached: false,
            detached_at_epoch: None,
            turn_meta: None,
        });

        sanitize_cold_restored_branches(&mut state, "2026-12-17T00:05:00Z");

        assert_eq!(
            state.side_branches[0].turn_status,
            Some(BranchTurnStatus::Idle)
        );
        match &state.entries[0] {
            TranscriptEntry::AssistantMessage { is_streaming, .. } => {
                assert!(!*is_streaming);
            }
            other => panic!("unexpected entry: {other:?}"),
        }
    }
}
