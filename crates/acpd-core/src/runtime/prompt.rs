//! Prompt dispatch, FIFO queuing, mid-turn steering, cancellation, cross-session delegation, and turn execution.

use std::collections::BTreeMap;
use std::time::Instant;

use serde_json::json;
use uuid::Uuid;

use crate::acp::{ContentBlock, SessionPromptResult, StopReason};
use crate::client::SteerOutcome;
use crate::config::HostPolicy;
use crate::error::AcpdError;
use crate::hub::{
    AgentActivityState, ComposerAttachmentKind, Envelope, PromptAttachmentInput,
    PromptCancelRequest, PromptDispatchMode, PromptQueueControlRequest, PromptSendRequest,
    ProviderAffinityRecord, SendToSessionRequest, SessionStatus, SteerPhase, TranscriptDeltaOp,
    TranscriptEntry,
};
use crate::now_rfc3339;
use crate::reducer::SessionState;

use super::hook::BeforePromptHookOutcome;
use super::{
    new_msg_id, AcpdEngine, LiveAgentHandle, ManagedSession, PendingBoundaryCompaction,
    QueuedPrompt,
};

impl AcpdEngine {
    pub(super) async fn handle_prompt_send(&self, corr_id: String, req: PromptSendRequest) {
        let cmid = req.client_message_id.clone();
        let mut disconnect_live: Option<LiveAgentHandle> = None;

        let (is_running, is_compacting, staged_config_snapshot) = {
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
                        disconnect_live = sess.live.take();
                        sess.live_synced_up_to_entry_id = None;
                        sess.state.header.is_connected = false;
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
            // A fresh user prompt resets the consecutive mid-turn auto-compact streak.
            sess.mid_turn_auto_compact_streak = 0;
            let is_compacting = sess.compacting;
            let running = is_compacting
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
            (running, is_compacting, merged_overrides)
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
            source_session_id: req.source_session_id,
            source_session_title: req.source_session_title,
            delegation_depth: req.delegation_depth,
            delegation_chain: req.delegation_chain,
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
            // While a compaction pass is active on `acp_sid`, never dispatch a concurrent
            // `session/prompt` or Tier-1 `_session/steering` onto the same upstream session.
            // Queue normal/steer follow-ups FIFO to execute immediately after compaction settles;
            // only explicit `force_interrupt` cancels the in-flight compaction pass.
            if is_compacting {
                if !has_prompt_content {
                    self.emit_ack(corr_id, Some("ignored_empty".to_string()), None);
                    return;
                }
                if req.dispatch_mode == PromptDispatchMode::Steer && req.force_interrupt {
                    let (client_opt, acp_sid_opt) = {
                        let mut map = self.inner.sessions.lock().await;
                        let Some(sess) = map.get_mut(&req.session_id) else {
                            self.emit_error(
                                corr_id,
                                "session_not_found",
                                format!("session \"{}\" not found", req.session_id),
                            );
                            return;
                        };
                        sess.steer_buffer.push_back(item);
                        sess.steer_phase = SteerPhase::Cancelling;
                        let sop = sess.steer_state_update_op();
                        self.push_ops_and_maybe_flush(sess, vec![sop]);
                        (
                            sess.live.as_ref().map(|l| l.client.clone()),
                            sess.state.acp_session_id.clone(),
                        )
                    };
                    if let (Some(client), Some(acp_sid)) = (client_opt, acp_sid_opt) {
                        let _ = client.cancel(&acp_sid).await;
                    }
                    let mut extra = BTreeMap::new();
                    if let Some(id) = cmid {
                        extra.insert("clientMessageId".to_string(), json!(id));
                    }
                    self.emit_ack_extra(corr_id, Some("steer_cancelling".to_string()), None, extra);
                    return;
                }
                let mut map = self.inner.sessions.lock().await;
                if let Some(sess) = map.get_mut(&req.session_id) {
                    sess.queued_prompts.push_back(item);
                    sess.state.header.queued_prompt_count = sess.queued_prompts.len() as u32;
                    let qop = sess.queue_replace_op();
                    self.push_ops_and_maybe_flush(sess, vec![qop]);
                }
                let mut extra = BTreeMap::new();
                if let Some(id) = cmid {
                    extra.insert("clientMessageId".to_string(), json!(id));
                }
                self.emit_ack_extra(corr_id, Some("queued".to_string()), None, extra);
                return;
            }
            match req.dispatch_mode {
                PromptDispatchMode::Steer => {
                    let (
                        client_opt,
                        acp_sid_opt,
                        agent_id,
                        advertised_method,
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
                            sess.steer_phase,
                            sess.steer_buffer.is_empty(),
                        )
                    };

                    // Tier 1: Native `_session/steering` (or advertised custom method) when:
                    // - Live agent advertised steering support
                    // - Not already in Tier-2 awaiting/cancelling & not forceInterrupt
                    // - No per-turn model/mode override that requires a new turn boundary
                    let can_try_tier1 = !req.force_interrupt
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
                            let mut steer_res = client
                                .steer_prompt(&acp_sid, blocks.clone(), &primary_method)
                                .await;
                            if matches!(steer_res, Ok(SteerOutcome::UnsupportedMethod)) {
                                let fallback_method = self
                                    .find_manifest(&agent_id)
                                    .await
                                    .map(|m| m.extensions.default_steer_method.clone())
                                    .filter(|m| !m.trim().is_empty() && m != &primary_method);
                                if let Some(fm) = fallback_method {
                                    steer_res = client.steer_prompt(&acp_sid, blocks, &fm).await;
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
                                    let reserved = {
                                        let mut map = self.inner.sessions.lock().await;
                                        map.get_mut(&req.session_id)
                                            .is_some_and(try_reserve_turn_status)
                                    };
                                    if reserved {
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
                                            engine.run_prompt_turn(session_id, item).await;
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
                    let (detail, should_cancel_now) = {
                        let mut map = self.inner.sessions.lock().await;
                        let Some(sess) = map.get_mut(&req.session_id) else {
                            self.emit_error(
                                corr_id,
                                "session_not_found",
                                format!("session \"{}\" not found", req.session_id),
                            );
                            return;
                        };
                        let escalate = req.force_interrupt
                            || sess.steer_phase == SteerPhase::AwaitingToolBoundary;
                        // Explicit user steering preempts any unattended auto-compaction pending
                        // for the next tool boundary.
                        if sess
                            .pending_compaction
                            .as_ref()
                            .is_some_and(|p| p.trigger == crate::acp::CompactionTrigger::Auto)
                        {
                            sess.pending_compaction = None;
                        }
                        if has_prompt_content {
                            sess.steer_buffer.push_back(item);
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
                        let sop = sess.steer_state_update_op();
                        self.push_ops_and_maybe_flush(sess, vec![sop]);
                        (detail, cancel_now)
                    };

                    if should_cancel_now {
                        self.cancel_pending_approvals_for_session(&req.session_id)
                            .await;
                        if let (Some(client), Some(acp_sid)) = (client_opt, acp_sid_opt) {
                            let _ = client.cancel(&acp_sid).await;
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
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(&req.session_id) {
                        sess.queued_prompts.push_back(item);
                        sess.state.header.queued_prompt_count = sess.queued_prompts.len() as u32;
                        let qop = sess.queue_replace_op();
                        self.push_ops_and_maybe_flush(sess, vec![qop]);
                    }
                    let mut extra = BTreeMap::new();
                    if let Some(id) = cmid {
                        extra.insert("clientMessageId".to_string(), json!(id));
                    }
                    self.emit_ack_extra(corr_id, Some("queued".to_string()), None, extra);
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
        let reserved = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            if try_reserve_turn_status(sess) {
                true
            } else {
                sess.queued_prompts.push_back(item.clone());
                sess.state.header.queued_prompt_count = sess.queued_prompts.len() as u32;
                let qop = sess.queue_replace_op();
                self.push_ops_and_maybe_flush(sess, vec![qop]);
                false
            }
        };

        let mut extra = BTreeMap::new();
        if let Some(id) = cmid {
            extra.insert("clientMessageId".to_string(), json!(id));
        }
        if !reserved {
            self.emit_ack_extra(corr_id, Some("queued".to_string()), None, extra);
            return;
        }
        self.emit_ack_extra(corr_id, Some("accepted".to_string()), None, extra);
        let engine = self.clone();
        let session_id = req.session_id;
        tokio::spawn(async move {
            engine.run_prompt_turn(session_id, item).await;
        });
    }

    pub(super) async fn handle_prompt_cancel(&self, corr_id: String, req: PromptCancelRequest) {
        self.cancel_pending_approvals_for_session(&req.session_id)
            .await;
        let (client_opt, acp_sid_opt) = {
            let mut map = self.inner.sessions.lock().await;
            match map.get_mut(&req.session_id) {
                Some(sess) => {
                    let mut ops = Vec::new();
                    sess.foreground_yield_tx = None;
                    sess.detached_bg_wait_gen = None;
                    sess.pending_compaction = None;
                    sess.mid_turn_auto_compact_streak = 0;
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
                    if !ops.is_empty() {
                        self.push_ops_and_maybe_flush(sess, ops);
                    }
                    (
                        sess.live.as_ref().map(|l| l.client.clone()),
                        sess.state.acp_session_id.clone(),
                    )
                }
                None => (None, None),
            }
        };
        if let (Some(client), Some(acp_sid)) = (client_opt, acp_sid_opt) {
            let _ = client.cancel(&acp_sid).await;
        }
        self.emit_ack(corr_id, Some("cancel_sent".to_string()), None);
    }

    pub(super) async fn handle_prompt_queue_control(
        &self,
        corr_id: String,
        req: PromptQueueControlRequest,
    ) {
        let mut drain_now: Option<QueuedPrompt> = None;
        {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            match req.action.as_str() {
                "update" => {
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
                "remove" => {
                    if let Some(target_id) = req.item_id.as_deref() {
                        sess.queued_prompts.retain(|q| q.id != target_id);
                    }
                    if sess.queued_prompts.is_empty() {
                        sess.is_queue_paused = false;
                        sess.queue_pause_reason = None;
                    }
                }
                "clear" => {
                    sess.queued_prompts.clear();
                    sess.is_queue_paused = false;
                    sess.queue_pause_reason = None;
                }
                "pause" => {
                    if !sess.queued_prompts.is_empty() {
                        sess.is_queue_paused = true;
                        sess.queue_pause_reason =
                            req.pause_reason.or_else(|| Some("manual".to_string()));
                    }
                }
                "resume" => {
                    sess.is_queue_paused = false;
                    sess.queue_pause_reason = None;
                    if try_reserve_turn_status(sess) {
                        drain_now = sess.queued_prompts.pop_front();
                        if drain_now.is_none() {
                            sess.state.header.status = SessionStatus::Idle;
                        }
                    }
                }
                other => {
                    self.emit_error(
                        corr_id,
                        "invalid_queue_action",
                        format!("unknown prompt.queue.control action \"{other}\""),
                    );
                    return;
                }
            }
            sess.state.header.queued_prompt_count = sess.queued_prompts.len() as u32;
            let qop = sess.queue_replace_op();
            self.push_ops_and_maybe_flush(sess, vec![qop]);
        }

        self.emit_ack(corr_id, Some("queue_updated".to_string()), None);
        if let Some(item) = drain_now {
            let engine = self.clone();
            let sid = req.session_id;
            tokio::spawn(async move {
                engine.run_prompt_turn(sid, item).await;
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
            let caller_bypass = if caller_is_local {
                match caller_sid {
                    Some(cid) => self
                        .inner
                        .sessions
                        .lock()
                        .await
                        .get(cid)
                        .map(|s| s.bypass_permissions),
                    None => None,
                }
            } else {
                None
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
            self.inner.sessions.lock().await.insert(
                sid.clone(),
                ManagedSession::new(
                    state,
                    self.inner.config.coalesce_window_ms,
                    Vec::new(),
                    None,
                    BTreeMap::new(),
                    effective_bypass,
                ),
            );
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
            source_session_id: req.caller_session_id,
            source_session_title: None,
            delegation_depth: Some(depth),
            delegation_chain: req.delegation_chain,
            config_overrides: BTreeMap::new(),
            restore_config_after_turn: BTreeMap::new(),
            created_at: now_rfc3339(),
            suppress_user_entry: false,
            before_prompt_evaluated: false,
        };

        if wait_for_turn {
            tokio::spawn(async move {
                engine.run_prompt_turn(sid_clone.clone(), item).await;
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
                engine.run_prompt_turn(sid_clone, item).await;
            });
        }
    }

    pub(super) fn run_prompt_turn(
        &self,
        session_id: String,
        initial_item: QueuedPrompt,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let mut next_item = Some(initial_item);

            while let Some(mut item) = next_item.take() {
                // 0. Evaluate opt-in `before_prompt` protocol hook (skipped for internal compaction
                //    continuations and items already evaluated during Tier-1 steer fallback).
                if !item.suppress_user_entry && !item.before_prompt_evaluated {
                    match self
                        .evaluate_before_prompt_hook(&session_id, &item.prompt, &item.blocks)
                        .await
                    {
                        BeforePromptHookOutcome::Continue { prompt, blocks } => {
                            apply_before_prompt_rewrite(&mut item, prompt, blocks);
                            item.before_prompt_evaluated = true;
                        }
                        BeforePromptHookOutcome::Reject { reason } => {
                            let mut map = self.inner.sessions.lock().await;
                            if let Some(sess) = map.get_mut(&session_id) {
                                let now = now_rfc3339();
                                let detail = format!("Prompt blocked by hook: {reason}");
                                sess.state.header.status = SessionStatus::Idle;
                                sess.state.header.activity_state = AgentActivityState::Idle;
                                sess.state.header.updated_at = Some(now);
                                let mut ops = vec![TranscriptDeltaOp::StatusUpdate {
                                    status: SessionStatus::Idle,
                                    activity_state: AgentActivityState::Idle,
                                    detail: Some(detail),
                                    last_stop_reason: None,
                                }];
                                if !sess.queued_prompts.is_empty() && !sess.is_queue_paused {
                                    sess.is_queue_paused = true;
                                    sess.queue_pause_reason = Some("error".to_string());
                                    ops.push(sess.queue_replace_op());
                                }
                                self.push_ops_and_maybe_flush(sess, ops);
                            }
                            return;
                        }
                    }
                }

                // 1. Apply user prompt into state & emit delta.
                let my_gen = {
                    let mut map = self.inner.sessions.lock().await;
                    let Some(sess) = map.get_mut(&session_id) else {
                        return;
                    };
                    sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
                    let g = sess.active_turn_gen;
                    sess.detached_bg_wait_gen = None;
                    sess.foreground_yield_tx = None;
                    sess.last_step_turn_usage = None;
                    sess.semantic.on_turn_started();
                    let ops = if item.suppress_user_entry {
                        let next_status = if sess.live.is_some() {
                            SessionStatus::Running
                        } else {
                            SessionStatus::Connecting
                        };
                        sess.state.header.status = next_status;
                        sess.state.header.activity_state = AgentActivityState::Thinking;
                        sess.state.header.updated_at = Some(now_rfc3339());
                        vec![TranscriptDeltaOp::StatusUpdate {
                            status: next_status,
                            activity_state: AgentActivityState::Thinking,
                            detail: None,
                            last_stop_reason: None,
                        }]
                    } else {
                        sess.state.apply_user_prompt_rich(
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
                        )
                    };
                    self.push_ops_and_maybe_flush(sess, ops);
                    g
                };

                // 2. Ensure live ACP connection via 3-tier cold resume.
                let (client, acp_sid) = match self.ensure_connected(&session_id).await {
                    Ok(pair) => pair,
                    Err(err) => {
                        self.mark_session_error(&session_id, err.to_string()).await;
                        return;
                    }
                };

                // 2.5. Apply per-item configOverrides (or staged deferred updates) safely at idle boundary.
                if !item.config_overrides.is_empty() {
                    self.apply_config_map_for_turn(
                        &session_id,
                        &client,
                        &acp_sid,
                        &item.config_overrides,
                    )
                    .await;
                }
                let restore_after_turn = item.restore_config_after_turn.clone();

                // 3. Build prompt blocks (prepending cross-provider delta or full handoff preamble).
                let handoff_prefix = {
                    let mut map = self.inner.sessions.lock().await;
                    map.get_mut(&session_id)
                        .and_then(|s| s.pending_handoff_context.take())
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

                // If a Tier-2 steer arrived during `Connecting` before we dispatched `session/prompt`,
                // cancel immediately and jump straight to the steer buffer without running stale work.
                let preempted_during_connect = {
                    let mut map = self.inner.sessions.lock().await;
                    map.get_mut(&session_id).and_then(|sess| {
                        if sess.steer_phase == SteerPhase::Cancelling
                            && !sess.steer_buffer.is_empty()
                        {
                            let steered = sess.steer_buffer.pop_front();
                            sess.steer_phase = SteerPhase::Idle;
                            let sop = sess.steer_state_update_op();
                            self.push_ops_and_maybe_flush(sess, vec![sop]);
                            steered
                        } else {
                            None
                        }
                    })
                };
                if let Some(steered_item) = preempted_during_connect {
                    next_item = Some(steered_item);
                    continue;
                }

                let yield_rx = {
                    let mut map = self.inner.sessions.lock().await;
                    let Some(sess) = map.get_mut(&session_id) else {
                        return;
                    };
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

                enum PromptSelect {
                    Completed(crate::error::Result<SessionPromptResult>),
                    YieldedToBackground(
                        tokio::task::JoinHandle<crate::error::Result<SessionPromptResult>>,
                    ),
                }

                let select_outcome = tokio::select! {
                    join_res = &mut prompt_task => {
                        let res = match join_res {
                            Ok(r) => r,
                            Err(err) => Err(AcpdError::Protocol(format!("prompt task aborted: {err}"))),
                        };
                        PromptSelect::Completed(res)
                    }
                    _ = yield_rx => PromptSelect::YieldedToBackground(prompt_task),
                };

                let (prompt_res, detached_task) = match select_outcome {
                    PromptSelect::Completed(res) => {
                        let mut map = self.inner.sessions.lock().await;
                        if let Some(sess) = map.get_mut(&session_id) {
                            sess.foreground_yield_tx = None;
                        }
                        (res, None)
                    }
                    PromptSelect::YieldedToBackground(handle) => {
                        let step_usage = {
                            let mut map = self.inner.sessions.lock().await;
                            map.get_mut(&session_id).and_then(|s| {
                                s.foreground_yield_tx = None;
                                s.detached_bg_wait_gen = Some(my_gen);
                                s.last_step_turn_usage.take()
                            })
                        };
                        (
                            Ok(SessionPromptResult {
                                stop_reason: StopReason::EndTurn,
                                usage: step_usage,
                                meta: None,
                            }),
                            Some(handle),
                        )
                    }
                };

                // Spawn detached waiter for a yielded `session/prompt` RPC so proactive background
                // timer wakeups settle back to `Idle` cleanly, while any newer user prompt (`gen`
                // incremented) cleanly supersedes the stale RPC completion without clobbering state.
                if let Some(handle) = detached_task {
                    let engine_bg = self.clone();
                    let sid_bg = session_id.clone();
                    tokio::spawn(async move {
                        let join_res = handle.await;
                        let Ok(Ok(res)) = join_res else {
                            let mut map = engine_bg.inner.sessions.lock().await;
                            if let Some(sess) = map.get_mut(&sid_bg) {
                                if sess.active_turn_gen == my_gen {
                                    sess.detached_bg_wait_gen = None;
                                }
                            }
                            return;
                        };
                        let next_after_wakeup = {
                            let mut map = engine_bg.inner.sessions.lock().await;
                            let Some(sess) = map.get_mut(&sid_bg) else {
                                return;
                            };
                            if sess.active_turn_gen != my_gen {
                                // Superseded by a newer foreground prompt turn — ignore stale end_turn.
                                return;
                            }
                            sess.detached_bg_wait_gen = None;
                            let bg_ids = sess.semantic.background_tool_call_ids().clone();
                            let mut ops = sess.state.apply_turn_result_with_background(
                                &res,
                                &now_rfc3339(),
                                None,
                                &bg_ids,
                            );
                            let _ = sess.semantic.on_turn_settled(res.stop_reason);
                            if sess.semantic.take_background_dirty() {
                                ops.push(sess.background_tasks_replace_op());
                            }
                            let mut popped = if !sess.steer_buffer.is_empty() {
                                let steered = sess.steer_buffer.pop_front();
                                sess.steer_phase = SteerPhase::Idle;
                                ops.push(sess.steer_state_update_op());
                                steered
                            } else {
                                None
                            };
                            if popped.is_none()
                                && res.stop_reason != StopReason::Cancelled
                                && !sess.is_queue_paused
                            {
                                let next_q = sess.queued_prompts.pop_front();
                                if next_q.is_some() {
                                    sess.state.header.queued_prompt_count =
                                        sess.queued_prompts.len() as u32;
                                    ops.push(sess.queue_replace_op());
                                }
                                popped = next_q;
                            }
                            engine_bg.push_ops_and_maybe_flush(sess, ops);
                            if let Some(batch) =
                                sess.coalescer.flush(&sid_bg, sess.state.next_seq())
                            {
                                sess.delta_ring.push(batch.clone());
                                engine_bg.emit_delta(batch);
                            }
                            if popped.is_some() {
                                try_reserve_turn_status(sess);
                            }
                            popped
                        };
                        if let Some(next_item) = next_after_wakeup {
                            engine_bg.run_prompt_turn(sid_bg, next_item).await;
                        }
                    });
                }

                // Ensure no orphaned pending approvals linger after a turn settles or aborts.
                self.cancel_pending_approvals_for_session(&session_id).await;

                // Restore any single-turn mode overrides (e.g. queued `/plan <args>`) safely after turn.
                if !restore_after_turn.is_empty() {
                    self.apply_config_map_for_turn(
                        &session_id,
                        &client,
                        &acp_sid,
                        &restore_after_turn,
                    )
                    .await;
                }

                // 4. Finalize turn (preserving detached background tasks), update provider affinity,
                //    and drain `steer_buffer` first (even after steer-cancel / paused queue),
                //    then strict FIFO `queued_prompts` on normal `end_turn` when unpaused.
                match prompt_res {
                    Ok(res) => {
                        let duration_ms = turn_start.elapsed().as_millis() as u64;
                        let settle_now = Instant::now();
                        let (queued_next, deferred_flush, scheduled_compaction) = {
                            let mut map = self.inner.sessions.lock().await;
                            let Some(sess) = map.get_mut(&session_id) else {
                                return;
                            };
                            let bg_ids = sess.semantic.background_tool_call_ids().clone();
                            let mut ops = sess.state.apply_turn_result_with_background(
                                &res,
                                &now_rfc3339(),
                                Some(duration_ms),
                                &bg_ids,
                            );
                            let settled_tel = sess.telemetry.on_turn_settle(
                                settle_now,
                                res.usage.as_ref(),
                                &self.inner.config.runtime.telemetry,
                            );
                            let resolved_limit = sess
                                .compaction_policy
                                .resolve_effective_limit(sess.state.usage.context_size)
                                .or(sess.upstream_effective_compact_limit);
                            let limit_changed =
                                sess.state.usage.effective_compact_limit != resolved_limit;
                            sess.state.usage.effective_compact_limit = resolved_limit;
                            if sess.state.apply_turn_telemetry(settled_tel) || limit_changed {
                                ops.push(TranscriptDeltaOp::UsageUpdate {
                                    usage: sess.state.usage.clone(),
                                });
                            }
                            let _ = sess.semantic.on_turn_settled(res.stop_reason);
                            if sess.semantic.take_background_dirty() {
                                ops.push(sess.background_tasks_replace_op());
                            }
                            if let Some(aid) = sess.state.acp_session_id.clone() {
                                let agent_id = sess.state.header.agent_id.clone();
                                let entry_count =
                                    sess.state
                                        .entries
                                        .iter()
                                        .filter(|e| {
                                            !crate::reducer::entry_is_detached(e)
                                                && crate::reducer::entry_branch_id(e).is_none()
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
                                let valid_settlement = (res.stop_reason
                                    == crate::acp::StopReason::Cancelled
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
                                    && (popped.is_none()
                                        || pc.trigger == crate::acp::CompactionTrigger::Manual)
                                {
                                    if let Some(steered) = popped.take() {
                                        sess.steer_buffer.push_front(steered);
                                        ops.push(sess.steer_state_update_op());
                                    }
                                    sess.compacting = true;
                                    if pc.trigger == crate::acp::CompactionTrigger::Auto {
                                        sess.last_auto_compacted_context_used =
                                            Some(sess.state.usage.context_used);
                                    }
                                    Some(pc)
                                } else {
                                    None
                                }
                            } else {
                                let post_turn_auto = popped.is_none()
                                    && res.stop_reason == crate::acp::StopReason::EndTurn
                                    && !sess.compacting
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
                                    sess.compacting = true;
                                    sess.last_auto_compacted_context_used =
                                        Some(sess.state.usage.context_used);
                                    Some(PendingBoundaryCompaction {
                                        instructions: None,
                                        trigger: crate::acp::CompactionTrigger::Auto,
                                        auto_continue: false,
                                        cancelling: false,
                                    })
                                } else {
                                    None
                                }
                            };

                            // Priority 2: Strict FIFO `queued_prompts` on normal unpaused turn end.
                            // Defer popping when compaction is about to run so the queued prompt
                            // remains visible & editable until compaction settles.
                            if popped.is_none()
                                && scheduled_compaction.is_none()
                                && res.stop_reason != crate::acp::StopReason::Cancelled
                                && !sess.is_queue_paused
                            {
                                let next_q = sess.queued_prompts.pop_front();
                                if next_q.is_some() {
                                    sess.state.header.queued_prompt_count =
                                        sess.queued_prompts.len() as u32;
                                    ops.push(sess.queue_replace_op());
                                }
                                popped = next_q;
                            }

                            let deferred_to_apply =
                                if popped.is_none() && !sess.deferred_config_updates.is_empty() {
                                    std::mem::take(&mut sess.deferred_config_updates)
                                } else {
                                    BTreeMap::new()
                                };

                            self.push_ops_and_maybe_flush(sess, ops);
                            if let Some(batch) =
                                sess.coalescer.flush(&session_id, sess.state.next_seq())
                            {
                                sess.delta_ring.push(batch.clone());
                                self.emit_delta(batch);
                            }
                            if popped.is_some() {
                                try_reserve_turn_status(sess);
                            }
                            (popped, deferred_to_apply, scheduled_compaction)
                        };
                        if !deferred_flush.is_empty() {
                            self.apply_config_map_for_turn(
                                &session_id,
                                &client,
                                &acp_sid,
                                &deferred_flush,
                            )
                            .await;
                        }
                        let mut next_after = queued_next;
                        if let Some(pc) = scheduled_compaction {
                            let compact_completed = matches!(
                                self.execute_session_compaction(
                                    &session_id,
                                    pc.instructions,
                                    pc.trigger,
                                    true,
                                )
                                .await,
                                Ok(true)
                            );
                            if pc.auto_continue && compact_completed {
                                let should_continue = {
                                    let mut map = self.inner.sessions.lock().await;
                                    if let Some(sess) = map.get_mut(&session_id) {
                                        if sess.steer_buffer.is_empty()
                                            && !sess.compacting
                                            && sess.state.header.status == SessionStatus::Idle
                                            && try_reserve_turn_status(sess)
                                        {
                                            sess.mid_turn_auto_compact_streak =
                                                sess.mid_turn_auto_compact_streak.saturating_add(1);
                                            true
                                        } else {
                                            false
                                        }
                                    } else {
                                        false
                                    }
                                };
                                if should_continue {
                                    next_after =
                                        Some(QueuedPrompt::auto_continue_after_compaction());
                                }
                            }
                            if next_after.is_none() {
                                next_after = self.pop_next_after_compaction(&session_id).await;
                            }
                        }
                        next_item = next_after;
                    }
                    Err(err) => {
                        self.mark_session_error(&session_id, err.to_string()).await;
                        return;
                    }
                }
            }
        })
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
            Immediate,
            ScheduledAwaitingBoundary,
            ScheduledCancelNow(crate::client::AcpClient, String),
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
                        sess.pending_compaction = Some(PendingBoundaryCompaction {
                            instructions: req.instructions.clone(),
                            trigger,
                            auto_continue: false,
                            cancelling: true,
                        });
                        CompactDispatch::ScheduledCancelNow(client, acp_sid)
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
                    // Atomically reserve compaction before releasing lock so concurrent prompts queue.
                    sess.compacting = true;
                    CompactDispatch::Immediate
                }
            }
        };

        match dispatch {
            CompactDispatch::Immediate => {
                let engine = self.clone();
                let sid = req.session_id.clone();
                let instructions = req.instructions.clone();
                self.emit_ack(corr_id, Some("compaction_started".to_string()), None);
                tokio::spawn(async move {
                    let _ = engine
                        .execute_session_compaction(&sid, instructions, trigger, true)
                        .await;
                    if let Some(next_item) = engine.pop_next_after_compaction(&sid).await {
                        engine.run_prompt_turn(sid, next_item).await;
                    }
                });
            }
            CompactDispatch::ScheduledCancelNow(client, acp_sid) => {
                self.cancel_pending_approvals_for_session(&req.session_id)
                    .await;
                let _ = client.cancel(&acp_sid).await;
                self.emit_ack(corr_id, Some("compaction_scheduled".to_string()), None);
            }
            CompactDispatch::ScheduledAwaitingBoundary => {
                self.emit_ack(corr_id, Some("compaction_scheduled".to_string()), None);
            }
        }
    }

    /// Pops the highest-priority prompt queued or force-steered while a compaction pass ran.
    async fn pop_next_after_compaction(&self, session_id: &str) -> Option<QueuedPrompt> {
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
        let popped = if !sess.steer_buffer.is_empty() {
            let steered = sess.steer_buffer.pop_front();
            if sess.steer_phase != SteerPhase::Idle {
                sess.steer_phase = SteerPhase::Idle;
                ops.push(sess.steer_state_update_op());
            }
            steered
        } else {
            if sess.steer_phase != SteerPhase::Idle {
                sess.steer_phase = SteerPhase::Idle;
                ops.push(sess.steer_state_update_op());
            }
            if !sess.is_queue_paused {
                let next_q = sess.queued_prompts.pop_front();
                if next_q.is_some() {
                    sess.state.header.queued_prompt_count = sess.queued_prompts.len() as u32;
                    ops.push(sess.queue_replace_op());
                }
                next_q
            } else {
                None
            }
        };
        if !ops.is_empty() {
            self.push_ops_and_maybe_flush(sess, ops);
            if let Some(batch) = sess.coalescer.flush(session_id, sess.state.next_seq()) {
                sess.delta_ring.push(batch.clone());
                self.emit_delta(batch);
            }
        }
        if popped.is_some() {
            try_reserve_turn_status(sess);
        }
        popped
    }

    /// Executes unified session compaction via native RPC (when advertised/configured) with
    /// automatic `-32601` fallback to the provider's `/compact` slash command (`ADR 0004`).
    pub(super) async fn execute_session_compaction(
        &self,
        session_id: &str,
        instructions: Option<String>,
        trigger: crate::acp::CompactionTrigger,
        pre_reserved: bool,
    ) -> crate::error::Result<bool> {
        enum CompactionOutcome {
            Completed(Option<String>),
            Cancelled,
            Failed(AcpdError),
        }

        let (agent_id, tokens_before, compact_entry_id, my_compact_gen) = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(session_id) else {
                return Err(AcpdError::NotFound(format!("session \"{session_id}\"")));
            };
            if !pre_reserved && sess.compacting {
                return Ok(false);
            }
            sess.compacting = true;
            sess.compaction_gen = sess.compaction_gen.wrapping_add(1);
            let gen = sess.compaction_gen;
            sess.active_compaction_gen = Some(gen);
            sess.compaction_summary_buf.clear();
            let before =
                (sess.state.usage.context_used > 0).then_some(sess.state.usage.context_used);
            sess.compaction_tokens_before = before;
            let cid = sess.state.next_entry_id("compact");
            let now = now_rfc3339();
            let ops = sess.state.apply_compaction_transition(
                Some(&cid),
                Some(crate::acp::CompactionStatus::InProgress),
                trigger,
                None,
                before,
                None,
                None,
                &now,
            );
            self.push_ops_and_maybe_flush(sess, ops);
            if let Some(batch) = sess.coalescer.flush(session_id, sess.state.next_seq()) {
                sess.delta_ring.push(batch.clone());
                self.emit_delta(batch);
            }
            (sess.state.header.agent_id.clone(), before, cid, gen)
        };

        let manifest = self.find_manifest(&agent_id).await;
        let slash_cmd = manifest
            .as_ref()
            .map(|m| m.extensions.compaction.slash_command.clone())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "/compact".to_string());
        let manifest_rpc = manifest
            .as_ref()
            .and_then(|m| m.extensions.compaction.rpc_method.clone());

        let connect_res = self.ensure_connected(session_id).await;
        let outcome = match connect_res {
            Err(err) => CompactionOutcome::Failed(err),
            Ok((client, acp_sid)) => {
                let advertised_rpc = {
                    let map = self.inner.sessions.lock().await;
                    map.get(session_id)
                        .and_then(|s| s.live.as_ref())
                        .and_then(|l| l.init_result.resolved_compact_method())
                };
                let rpc_method = advertised_rpc.or(manifest_rpc);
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
            }
        };

        let mut map = self.inner.sessions.lock().await;
        if let Some(sess) = map.get_mut(session_id) {
            if sess.active_compaction_gen != Some(my_compact_gen) {
                return match outcome {
                    CompactionOutcome::Completed(_) | CompactionOutcome::Cancelled => Ok(false),
                    CompactionOutcome::Failed(err) => Err(err),
                };
            }
            sess.active_compaction_gen = None;
            sess.compacting = false;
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
                    } if id == &compact_entry_id
                )
            });
            let mut ops = match &outcome {
                CompactionOutcome::Completed(summary) if still_in_progress => {
                    sess.state.apply_compaction_transition(
                        Some(&compact_entry_id),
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
                        Some(&compact_entry_id),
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
                    sess.state.apply_compaction_transition(
                        Some(&compact_entry_id),
                        Some(crate::acp::CompactionStatus::Failed),
                        trigger,
                        None,
                        baseline_before,
                        display_after,
                        Some(err.to_string()),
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
            // If `ensure_connected` transitioned a cold session into `Connecting`, settle back
            // to `Idle` so queued prompts and subsequent turns are never wedged.
            if sess.state.header.status == SessionStatus::Connecting {
                sess.state.header.status = SessionStatus::Idle;
                sess.state.header.activity_state = AgentActivityState::Idle;
                sess.state.header.updated_at = Some(now.clone());
                ops.push(TranscriptDeltaOp::StatusUpdate {
                    status: SessionStatus::Idle,
                    activity_state: AgentActivityState::Idle,
                    detail: None,
                    last_stop_reason: None,
                });
            }
            self.push_ops_and_maybe_flush(sess, ops);
            if let Some(batch) = sess.coalescer.flush(session_id, sess.state.next_seq()) {
                sess.delta_ring.push(batch.clone());
                self.emit_delta(batch);
            }
        }
        match outcome {
            CompactionOutcome::Completed(_) => Ok(true),
            CompactionOutcome::Cancelled => Ok(false),
            CompactionOutcome::Failed(err) => Err(err),
        }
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
        for (config_id, value) in overrides {
            if config_id == "mode" && value == bypass_mode_id {
                let mut map = self.inner.sessions.lock().await;
                if let Some(sess) = map.get_mut(session_id) {
                    sess.bypass_permissions = true;
                    sess.state.header.current_mode_id = Some(bypass_mode_id.to_string());
                }
                continue;
            }
            match client.set_config_option(acp_sid, config_id, value).await {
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
                        let _ = client.set_model(acp_sid, value).await;
                    } else if config_id == "mode" {
                        let _ = client.set_mode(acp_sid, value).await;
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

    pub(super) async fn mark_session_error(&self, session_id: &str, message: String) {
        self.cancel_pending_approvals_for_session(session_id).await;
        let mut map = self.inner.sessions.lock().await;
        if let Some(sess) = map.get_mut(session_id) {
            let now = now_rfc3339();
            let bg_ids = sess.semantic.background_tool_call_ids().clone();
            let mut ops = sess.state.finalize_open_entries_excluding(
                &now,
                crate::acp::ToolCallStatus::Failed,
                &bg_ids,
            );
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
        }
    }
}

/// Converts Hub Protocol v1 `ComposerAttachment` payloads on `prompt.send` into ACP
/// [`ContentBlock`] items when the sender (such as `polyglot-web`) does not pre-build `blocks`.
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

/// Atomically reserves turn execution under the `sessions` lock so concurrent
/// `prompt.send` / `switch_provider` / `compact` commands arriving while an
/// async `before_prompt` hook awaits a Host RPC see a busy session and queue
/// cleanly instead of racing into duplicate turns.
fn try_reserve_turn_status(sess: &mut ManagedSession) -> bool {
    if sess.compacting
        || matches!(
            sess.state.header.status,
            SessionStatus::Running | SessionStatus::Connecting | SessionStatus::NeedsPermission
        )
    {
        return false;
    }
    sess.state.header.status = if sess.live.is_some() {
        SessionStatus::Running
    } else {
        SessionStatus::Connecting
    };
    true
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
