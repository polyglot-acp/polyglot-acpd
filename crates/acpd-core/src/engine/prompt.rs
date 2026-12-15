//! Prompt dispatch, FIFO queuing, mid-turn steering, cancellation, cross-session delegation, and turn execution.

use std::collections::BTreeMap;
use std::time::Instant;

use serde_json::json;
use uuid::Uuid;

use crate::acp::ContentBlock;
use crate::hub::{
    AgentActivityState, ComposerAttachmentKind, Envelope, PromptAttachmentInput,
    PromptCancelRequest, PromptDispatchMode, PromptQueueControlRequest, PromptSendRequest,
    ProviderAffinityRecord, SendToSessionRequest, SessionStatus, TranscriptDeltaOp,
    TranscriptEntry,
};
use crate::now_rfc3339;
use crate::reducer::SessionState;

use super::{
    new_msg_id, AcpdEngine, LiveAgentHandle, ManagedSession, QueuedPrompt, MAX_DELEGATION_DEPTH,
};

impl AcpdEngine {
    pub(super) async fn handle_prompt_send(&self, corr_id: String, req: PromptSendRequest) {
        let cmid = req.client_message_id.clone();
        let mut disconnect_live: Option<LiveAgentHandle> = None;

        let is_running = {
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
                    if !matches!(
                        sess.state.header.status,
                        SessionStatus::Running
                            | SessionStatus::Connecting
                            | SessionStatus::NeedsPermission
                    ) {
                        disconnect_live = sess.live.take();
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
            matches!(
                sess.state.header.status,
                SessionStatus::Running | SessionStatus::Connecting | SessionStatus::NeedsPermission
            )
        };

        if let Some(mut live) = disconnect_live {
            live.client.close().await;
            if let Some(mut child) = live.child.take() {
                child.kill_tree().await;
            }
        }

        let blocks = if req.blocks.is_empty() && !req.attachments.is_empty() {
            build_blocks_from_attachments(&req.prompt, &req.attachments)
        } else {
            req.blocks
        };
        let attachment_summaries = req
            .attachments
            .into_iter()
            .map(PromptAttachmentInput::into_summary)
            .collect();

        let item = QueuedPrompt {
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
            created_at: now_rfc3339(),
        };

        if is_running {
            match req.dispatch_mode {
                PromptDispatchMode::Steer => {
                    let (client_opt, acp_sid_opt, agent_id) = {
                        let map = self.inner.sessions.lock().await;
                        let sess = map.get(&req.session_id).unwrap();
                        (
                            sess.live.as_ref().map(|l| l.client.clone()),
                            sess.state.acp_session_id.clone(),
                            sess.state.header.agent_id.clone(),
                        )
                    };
                    let steer_method = self
                        .find_manifest(&agent_id)
                        .await
                        .map(|m| m.extensions.default_steer_method.clone())
                        .unwrap_or_else(|| "session/steer".to_string());

                    if let (Some(client), Some(acp_sid)) = (client_opt, acp_sid_opt) {
                        let blocks = if item.blocks.is_empty() {
                            vec![ContentBlock::Text {
                                text: item.prompt.clone(),
                            }]
                        } else {
                            item.blocks.clone()
                        };
                        match client.steer_prompt(&acp_sid, blocks, &steer_method).await {
                            Ok(true) => {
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
                            Ok(false) => {
                                let _ = client.cancel(&acp_sid).await;
                                let mut map = self.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&req.session_id) {
                                    sess.queued_prompts.push_front(item);
                                    sess.state.header.queued_prompt_count =
                                        sess.queued_prompts.len() as u32;
                                    let qop = sess.queue_replace_op();
                                    self.push_ops_and_maybe_flush(sess, vec![qop]);
                                }
                                let mut extra = BTreeMap::new();
                                if let Some(id) = cmid {
                                    extra.insert("clientMessageId".to_string(), json!(id));
                                }
                                self.emit_ack_extra(
                                    corr_id,
                                    Some("steer_fallback_queued".to_string()),
                                    None,
                                    extra,
                                );
                                return;
                            }
                            Err(err) => {
                                self.emit_error(corr_id, "steer_failed", err.to_string());
                                return;
                            }
                        }
                    }
                }
                PromptDispatchMode::Enqueue | PromptDispatchMode::Normal => {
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

        let mut extra = BTreeMap::new();
        if let Some(id) = cmid {
            extra.insert("clientMessageId".to_string(), json!(id));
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
                    if !sess.queued_prompts.is_empty() {
                        sess.is_queue_paused = true;
                        sess.queue_pause_reason = Some("cancelled".to_string());
                        let qop = sess.queue_replace_op();
                        self.push_ops_and_maybe_flush(sess, vec![qop]);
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
                "reorder" => {
                    if let (Some(old_i), Some(new_i)) = (req.old_index, req.new_index) {
                        let len = sess.queued_prompts.len();
                        if old_i < len && new_i < len && old_i != new_i {
                            if let Some(moved) = sess.queued_prompts.remove(old_i) {
                                sess.queued_prompts.insert(new_i, moved);
                            }
                        }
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
                    let idle = !matches!(
                        sess.state.header.status,
                        SessionStatus::Running
                            | SessionStatus::Connecting
                            | SessionStatus::NeedsPermission
                    );
                    if idle {
                        drain_now = sess.queued_prompts.pop_front();
                    }
                }
                "promote" => {
                    if let Some(target_id) = req.item_id.as_deref() {
                        if let Some(idx) =
                            sess.queued_prompts.iter().position(|q| q.id == target_id)
                        {
                            if let Some(item) = sess.queued_prompts.remove(idx) {
                                let idle = !matches!(
                                    sess.state.header.status,
                                    SessionStatus::Running
                                        | SessionStatus::Connecting
                                        | SessionStatus::NeedsPermission
                                );
                                if idle {
                                    drain_now = Some(item);
                                } else {
                                    sess.queued_prompts.push_front(item);
                                }
                            }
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
        if req.delegation_chain.len() >= MAX_DELEGATION_DEPTH {
            self.emit_error(
                corr_id,
                "max_depth_exceeded",
                format!("maximum delegation depth ({MAX_DELEGATION_DEPTH}) exceeded"),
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
            let agent_id = req.agent_id.unwrap_or(default_agent);
            let state = SessionState::new(
                sid.clone(),
                Some(self.inner.config.node_id.clone()),
                req.project_id,
                req.workspace_path.unwrap_or_default(),
                agent_id,
                req.title.unwrap_or_else(|| "Delegated Session".to_string()),
                &now_rfc3339(),
            );
            self.inner.sessions.lock().await.insert(
                sid.clone(),
                ManagedSession::new(
                    state,
                    self.inner.config.coalesce_window_ms,
                    Vec::new(),
                    None,
                    BTreeMap::new(),
                    false,
                ),
            );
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
            created_at: now_rfc3339(),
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

    pub(super) async fn run_prompt_turn(&self, session_id: String, initial_item: QueuedPrompt) {
        let mut next_item = Some(initial_item);

        while let Some(item) = next_item.take() {
            // 1. Apply user prompt into state & emit delta.
            {
                let mut map = self.inner.sessions.lock().await;
                let Some(sess) = map.get_mut(&session_id) else {
                    return;
                };
                let ops = sess.state.apply_user_prompt_rich(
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
                );
                self.push_ops_and_maybe_flush(sess, ops);
            }

            // 2. Ensure live ACP connection via 3-tier cold resume.
            let (client, acp_sid) = match self.ensure_connected(&session_id).await {
                Ok(pair) => pair,
                Err(err) => {
                    self.mark_session_error(&session_id, err.to_string()).await;
                    return;
                }
            };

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

            let turn_start = Instant::now();
            let prompt_res = client.prompt(&acp_sid, prompt_blocks).await;

            // Ensure no orphaned pending approvals linger after a turn settles or aborts.
            self.cancel_pending_approvals_for_session(&session_id).await;

            // 4. Finalize turn, update in-memory provider affinity, and drain FIFO queue if unpaused.
            match prompt_res {
                Ok(res) => {
                    let duration_ms = turn_start.elapsed().as_millis() as u64;
                    let queued_next = {
                        let mut map = self.inner.sessions.lock().await;
                        let Some(sess) = map.get_mut(&session_id) else {
                            return;
                        };
                        let mut ops =
                            sess.state
                                .apply_turn_result(&res, &now_rfc3339(), Some(duration_ms));
                        if let Some(aid) = sess.state.acp_session_id.clone() {
                            let agent_id = sess.state.header.agent_id.clone();
                            let entry_count = sess.state.entries.len() as u64;
                            sess.provider_affinities.insert(
                                agent_id,
                                ProviderAffinityRecord {
                                    acp_session_id: aid,
                                    synced_entry_count: entry_count,
                                },
                            );
                            ops.push(sess.affinities_replace_op());
                        }
                        let popped = if res.stop_reason == crate::acp::StopReason::Cancelled
                            || sess.is_queue_paused
                        {
                            None
                        } else {
                            let popped = sess.queued_prompts.pop_front();
                            if popped.is_some() {
                                sess.state.header.queued_prompt_count =
                                    sess.queued_prompts.len() as u32;
                                ops.push(sess.queue_replace_op());
                            }
                            popped
                        };
                        self.push_ops_and_maybe_flush(sess, ops);
                        if let Some(batch) =
                            sess.coalescer.flush(&session_id, sess.state.next_seq())
                        {
                            sess.delta_ring.push(batch.clone());
                            self.emit_delta(batch);
                        }
                        popped
                    };
                    next_item = queued_next;
                }
                Err(err) => {
                    self.mark_session_error(&session_id, err.to_string()).await;
                    return;
                }
            }
        }
    }

    pub(super) async fn mark_session_error(&self, session_id: &str, message: String) {
        self.cancel_pending_approvals_for_session(session_id).await;
        let mut map = self.inner.sessions.lock().await;
        if let Some(sess) = map.get_mut(session_id) {
            let now = now_rfc3339();
            let mut ops = sess
                .state
                .finalize_all_open_entries(&now, crate::acp::ToolCallStatus::Failed);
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

/// Maximum staged image file size inlined into ACP `ContentBlock::Image`
/// when `prompt.send` references a staged file path instead of inline base64.
const MAX_INLINE_IMAGE_FILE_BYTES: u64 = 8 * 1024 * 1024;

/// Converts Hub Protocol v1 `ComposerAttachment` payloads on `prompt.send` into ACP
/// [`ContentBlock`] items when the sender (such as `polyglot-web`) does not pre-build `blocks`.
pub(super) fn build_blocks_from_attachments(
    prompt: &str,
    attachments: &[PromptAttachmentInput],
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
                        let mime_type = att
                            .mime_type
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string)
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
                        if meta.is_file() && meta.len() <= MAX_INLINE_IMAGE_FILE_BYTES {
                            if let Ok(bytes) = std::fs::read(path) {
                                blocks.push(ContentBlock::Image {
                                    data: crate::transfer::base64_encode(&bytes),
                                    mime_type,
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
                    let open = if attrs.is_empty() {
                        "<polyglot_quote>".to_string()
                    } else {
                        format!("<polyglot_quote {}>", attrs.join(" "))
                    };
                    let mut block = format!("{open}\n{quoted}\n</polyglot_quote>");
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
