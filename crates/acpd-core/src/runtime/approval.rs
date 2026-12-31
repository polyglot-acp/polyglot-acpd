//! Single-winner approval arbitration for permissions, elicitations, and interactive agent prompts.

use serde_json::{json, Value};
use uuid::Uuid;

use crate::acp::{
    error_codes, ElicitationRequest, ElicitationResponse, JsonRpcError, PermissionOption,
    PermissionRequest,
};
use crate::hub::{
    AgentActivityState, ApprovalDecideRequest, ApprovalKind, ApprovalOutcome,
    ApprovalRequestedEvent, ApprovalResolvedEvent, Envelope, PendingPermissionPayload,
    SessionStatus, TranscriptDeltaOp,
};
use crate::now_rfc3339;
use crate::providers::grok::{
    encode_grok_ask_user_response, normalize_grok_ask_user_question, GrokAskUserQuestionParams,
    ASK_USER_QUESTION_METHOD,
};
use crate::transport::RequestResponder;

use super::hook::PermissionHookOutcome;
use super::{new_msg_id, AcpdEngine, ApprovalResponderKind, PendingApprovalEntry};

impl AcpdEngine {
    /// Returns a cloned active pending approval by `(session_id, approval_id)` for on-demand
    /// approval detail pagination (`ADR 0007 §4.7`).
    pub async fn pending_approval_by_id(
        &self,
        session_id: &str,
        approval_id: &str,
    ) -> Option<ApprovalRequestedEvent> {
        let approvals = self.inner.approvals.lock().await;
        approvals
            .get(approval_id)
            .filter(|a| a.event.session_id == session_id)
            .map(|a| a.event.clone())
    }

    /// Returns all active pending approvals for `session_id` (used for snapshot / subscribe replay).
    pub async fn pending_approvals_for(&self, session_id: &str) -> Vec<ApprovalRequestedEvent> {
        self.inner
            .approvals
            .lock()
            .await
            .values()
            .filter(|a| a.event.session_id == session_id)
            .map(|a| a.event.clone())
            .collect()
    }

    pub(super) async fn handle_approval_decide(&self, corr_id: String, req: ApprovalDecideRequest) {
        let pending = { self.inner.approvals.lock().await.remove(&req.approval_id) };
        let Some(entry) = pending else {
            self.emit_error(
                corr_id,
                "approval_already_resolved",
                format!(
                    "approval \"{}\" is unknown or already resolved",
                    req.approval_id
                ),
            );
            return;
        };

        let wire_result = match (&entry.kind, &req.outcome) {
            (
                ApprovalResponderKind::Permission,
                ApprovalOutcome::PermissionSelected { option_id },
            ) => {
                json!({ "outcome": { "outcome": "selected", "optionId": option_id } })
            }
            (ApprovalResponderKind::Permission, _) => {
                json!({ "outcome": { "outcome": "cancelled" } })
            }
            (
                ApprovalResponderKind::Elicitation,
                ApprovalOutcome::ElicitationAccept { content },
            ) => {
                let mut obj = json!({ "action": "accept" });
                if let Some(c) = content {
                    obj["content"] = serde_json::to_value(c).unwrap_or_else(|_| json!({}));
                }
                obj
            }
            (ApprovalResponderKind::Elicitation, ApprovalOutcome::ElicitationDecline) => {
                json!({ "action": "decline" })
            }
            (ApprovalResponderKind::Elicitation, _) => {
                json!({ "action": "cancel" })
            }
            (
                ApprovalResponderKind::GrokAskUser { question_keys },
                ApprovalOutcome::ElicitationAccept { content },
            ) => {
                let resp = ElicitationResponse {
                    action: "accept".to_string(),
                    content: content.clone(),
                    meta: None,
                };
                serde_json::to_value(encode_grok_ask_user_response(&resp, question_keys))
                    .unwrap_or_else(|_| json!({ "outcome": "cancelled" }))
            }
            (ApprovalResponderKind::GrokAskUser { .. }, _) => {
                json!({ "outcome": "cancelled" })
            }
        };

        if let Err(err) = entry.responder.reply_result(wire_result).await {
            // Even when the upstream transport already closed, clear `NeedsPermission` and
            // pending-approval flags when no other approvals remain for this session so the
            // session can never stay permanently wedged in `NeedsPermission`.
            {
                let mut map = self.inner.sessions.lock().await;
                let approvals = self.inner.approvals.lock().await;
                let remaining_perm = approvals.values().any(|a| {
                    a.event.session_id == entry.event.session_id
                        && a.event.kind == ApprovalKind::Permission
                });
                let remaining_q = approvals.values().any(|a| {
                    a.event.session_id == entry.event.session_id
                        && a.event.kind == ApprovalKind::Question
                });
                if let Some(sess) = map.get_mut(&entry.event.session_id) {
                    sess.state.header.has_pending_permission = remaining_perm;
                    sess.state.header.has_pending_question = remaining_q;
                    if !remaining_perm
                        && !remaining_q
                        && sess.state.header.status == SessionStatus::NeedsPermission
                    {
                        let (next_status, next_activity) = if sess.live.is_some() {
                            (SessionStatus::Running, AgentActivityState::Working)
                        } else {
                            (SessionStatus::Idle, AgentActivityState::Idle)
                        };
                        sess.state.header.status = next_status;
                        sess.state.header.activity_state = next_activity;
                        sess.state.touch_updated_at_if_allowed(&now_rfc3339());
                        self.push_ops_and_maybe_flush(
                            sess,
                            vec![TranscriptDeltaOp::StatusUpdate {
                                status: next_status,
                                activity_state: next_activity,
                                detail: None,
                                last_stop_reason: None,
                            }],
                        );
                        if let Some(batch) = sess
                            .coalescer
                            .flush(&entry.event.session_id, sess.state.next_seq())
                        {
                            sess.delta_ring.push(batch.clone());
                            self.emit_delta(batch);
                        }
                    }
                }
            }
            self.emit_error(corr_id, "approval_reply_failed", err.to_string());
            return;
        }

        // Restore session running status only when no other pending approvals remain.
        {
            let mut map = self.inner.sessions.lock().await;
            let approvals = self.inner.approvals.lock().await;
            let remaining_perm = approvals.values().any(|a| {
                a.event.session_id == entry.event.session_id
                    && a.event.kind == ApprovalKind::Permission
            });
            let remaining_q = approvals.values().any(|a| {
                a.event.session_id == entry.event.session_id
                    && a.event.kind == ApprovalKind::Question
            });
            if let Some(sess) = map.get_mut(&entry.event.session_id) {
                sess.state.header.has_pending_permission = remaining_perm;
                sess.state.header.has_pending_question = remaining_q;
                if !remaining_perm
                    && !remaining_q
                    && sess.state.header.status == SessionStatus::NeedsPermission
                {
                    sess.state.header.status = SessionStatus::Running;
                    sess.state.header.activity_state = AgentActivityState::Working;
                    self.push_ops_and_maybe_flush(
                        sess,
                        vec![TranscriptDeltaOp::StatusUpdate {
                            status: SessionStatus::Running,
                            activity_state: AgentActivityState::Working,
                            detail: None,
                            last_stop_reason: None,
                        }],
                    );
                }
            }
        }

        let resolved = ApprovalResolvedEvent {
            approval_id: entry.event.approval_id,
            node_id: Some(self.inner.config.node_id.clone()),
            session_id: entry.event.session_id,
            winner_device_id: req.decided_by_device_id,
            resolved_at: now_rfc3339(),
            outcome: req.outcome,
            already_resolved: false,
        };
        let mut env = Envelope::new(
            new_msg_id(),
            "approval.resolved",
            now_rfc3339(),
            serde_json::to_value(resolved).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        env.correlation_id = Some(corr_id);
        self.emit(env);
    }

    pub(super) async fn handle_agent_incoming_request(
        &self,
        session_id: &str,
        expected_conn_id: Option<u64>,
        req: crate::transport::IncomingRequest,
    ) {
        let approval_id = format!("apr_{}", Uuid::new_v4().simple());
        let now = now_rfc3339();

        match req.method.as_str() {
            "session/request_permission" => {
                let Some(params) = req.params else {
                    let _ = req
                        .responder
                        .reply_error(JsonRpcError {
                            code: error_codes::INVALID_PARAMS,
                            message: "Missing params for session/request_permission".to_string(),
                            data: None,
                        })
                        .await;
                    return;
                };
                let parsed: PermissionRequest = match serde_json::from_value(params) {
                    Ok(p) => p,
                    Err(err) => {
                        let _ = req
                            .responder
                            .reply_error(JsonRpcError {
                                code: error_codes::INVALID_PARAMS,
                                message: err.to_string(),
                                data: None,
                            })
                            .await;
                        return;
                    }
                };

                // Honor session-level bypass-permissions policy immediately with zero round-trip.
                let bypass = {
                    let map = self.inner.sessions.lock().await;
                    map.get(session_id)
                        .map(|s| s.bypass_permissions)
                        .unwrap_or(false)
                };
                if bypass {
                    if let Some(opt_id) = pick_auto_allow_option(&parsed.options) {
                        let _ = req
                            .responder
                            .reply_result(json!({
                                "outcome": { "outcome": "selected", "optionId": opt_id }
                            }))
                            .await;
                        return;
                    }
                }

                let tc_title = parsed
                    .tool_call
                    .get("title")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                let tc_id = parsed
                    .tool_call
                    .get("toolCallId")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                let tc_kind = parsed
                    .tool_call
                    .get("kind")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                let pending_perm = PendingPermissionPayload {
                    tool_call_id: tc_id,
                    tool_name: tc_title.clone(),
                    title: tc_title,
                    kind: tc_kind,
                    command_preview: None,
                    tool_call: parsed.tool_call,
                    options: parsed.options,
                };

                // Evaluate opt-in `on_permission_request` protocol hook before surfacing interactive UI.
                match self
                    .evaluate_permission_hook(session_id, None, &pending_perm)
                    .await
                {
                    PermissionHookOutcome::Allow { option_id } => {
                        let resolved_opt = option_id
                            .filter(|id| pending_perm.options.iter().any(|o| o.option_id == *id))
                            .or_else(|| pick_auto_allow_option(&pending_perm.options));
                        if let Some(opt_id) = resolved_opt {
                            let _ = req
                                .responder
                                .reply_result(json!({
                                    "outcome": { "outcome": "selected", "optionId": opt_id }
                                }))
                                .await;
                            return;
                        }
                    }
                    PermissionHookOutcome::Deny { option_id, .. } => {
                        let resolved_opt = option_id
                            .filter(|id| pending_perm.options.iter().any(|o| o.option_id == *id));
                        let wire_result = match resolved_opt {
                            Some(opt_id) => json!({
                                "outcome": { "outcome": "selected", "optionId": opt_id }
                            }),
                            None => json!({ "outcome": { "outcome": "cancelled" } }),
                        };
                        let _ = req.responder.reply_result(wire_result).await;
                        return;
                    }
                    PermissionHookOutcome::Ask => {}
                }

                let event = ApprovalRequestedEvent {
                    approval_id: approval_id.clone(),
                    node_id: Some(self.inner.config.node_id.clone()),
                    session_id: session_id.to_string(),
                    branch_id: None,
                    kind: ApprovalKind::Permission,
                    received_at: now,
                    expires_at: None,
                    permission: Some(pending_perm),
                    question: None,
                };
                self.register_and_emit_approval(
                    session_id,
                    expected_conn_id,
                    approval_id,
                    event,
                    req.responder,
                    ApprovalResponderKind::Permission,
                )
                .await;
            }
            "elicitation/create" => {
                let parsed: ElicitationRequest = match req
                    .params
                    .ok_or_else(|| "missing params".to_string())
                    .and_then(|v| serde_json::from_value(v).map_err(|e| e.to_string()))
                {
                    Ok(p) => p,
                    Err(msg) => {
                        let _ = req
                            .responder
                            .reply_error(JsonRpcError {
                                code: error_codes::INVALID_PARAMS,
                                message: msg,
                                data: None,
                            })
                            .await;
                        return;
                    }
                };
                let event = ApprovalRequestedEvent {
                    approval_id: approval_id.clone(),
                    node_id: Some(self.inner.config.node_id.clone()),
                    session_id: session_id.to_string(),
                    branch_id: None,
                    kind: ApprovalKind::Question,
                    received_at: now,
                    expires_at: None,
                    permission: None,
                    question: serde_json::to_value(parsed).ok(),
                };
                self.register_and_emit_approval(
                    session_id,
                    expected_conn_id,
                    approval_id,
                    event,
                    req.responder,
                    ApprovalResponderKind::Elicitation,
                )
                .await;
            }
            ASK_USER_QUESTION_METHOD => {
                let parsed: GrokAskUserQuestionParams = match req
                    .params
                    .ok_or_else(|| "missing params".to_string())
                    .and_then(|v| serde_json::from_value(v).map_err(|e| e.to_string()))
                {
                    Ok(p) => p,
                    Err(msg) => {
                        let _ = req
                            .responder
                            .reply_error(JsonRpcError {
                                code: error_codes::INVALID_PARAMS,
                                message: msg,
                                data: None,
                            })
                            .await;
                        return;
                    }
                };
                let (elicit, question_keys) = normalize_grok_ask_user_question(&parsed);
                let event = ApprovalRequestedEvent {
                    approval_id: approval_id.clone(),
                    node_id: Some(self.inner.config.node_id.clone()),
                    session_id: session_id.to_string(),
                    branch_id: None,
                    kind: ApprovalKind::Question,
                    received_at: now,
                    expires_at: None,
                    permission: None,
                    question: serde_json::to_value(elicit).ok(),
                };
                self.register_and_emit_approval(
                    session_id,
                    expected_conn_id,
                    approval_id,
                    event,
                    req.responder,
                    ApprovalResponderKind::GrokAskUser { question_keys },
                )
                .await;
            }
            other => {
                let _ = req
                    .responder
                    .reply_error(JsonRpcError {
                        code: error_codes::METHOD_NOT_FOUND,
                        message: format!("Client does not implement method \"{other}\"."),
                        data: None,
                    })
                    .await;
            }
        }
    }

    pub(super) fn emit_approval_requested(&self, event: &ApprovalRequestedEvent) {
        let mut env = Envelope::new(
            new_msg_id(),
            "approval.requested",
            now_rfc3339(),
            serde_json::to_value(event).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        self.emit(env);
    }

    /// Clears permission/question flags (restoring `NeedsPermission -> Running` while an
    /// active turn or compaction is winding down) and drains all pending approvals for
    /// `session_id` while the caller ALREADY holds `self.inner.sessions`, preserving the
    /// canonical `sessions -> approvals` lock order.
    pub(super) async fn drain_approvals_for_interrupt_under_sessions_lock(
        &self,
        session_id: &str,
        sess: &mut super::ManagedSession,
        ops: &mut Vec<TranscriptDeltaOp>,
    ) -> Vec<PendingApprovalEntry> {
        sess.state.header.has_pending_permission = false;
        sess.state.header.has_pending_question = false;
        if sess.state.header.status == SessionStatus::NeedsPermission {
            sess.state.header.status = SessionStatus::Running;
            sess.state.header.activity_state = AgentActivityState::Working;
            ops.push(TranscriptDeltaOp::StatusUpdate {
                status: SessionStatus::Running,
                activity_state: AgentActivityState::Working,
                detail: None,
                last_stop_reason: None,
            });
        }
        self.drain_pending_approvals_under_sessions_lock(session_id)
            .await
    }

    /// Drains all pending approvals for `session_id` while the caller ALREADY holds
    /// `self.inner.sessions`, preserving the canonical `sessions -> approvals` lock order so no
    /// concurrent turn starting after teardown can have its newly registered approval cancelled.
    pub(super) async fn drain_pending_approvals_under_sessions_lock(
        &self,
        session_id: &str,
    ) -> Vec<PendingApprovalEntry> {
        let mut approvals = self.inner.approvals.lock().await;
        let keys: Vec<String> = approvals
            .iter()
            .filter(|(_, entry)| entry.event.session_id == session_id)
            .map(|(k, _)| k.clone())
            .collect();
        keys.into_iter()
            .filter_map(|k| approvals.remove(&k))
            .collect()
    }

    pub(super) async fn finish_cancelled_approvals(&self, drained: Vec<PendingApprovalEntry>) {
        for entry in drained {
            let (wire_result, outcome) = match entry.kind {
                ApprovalResponderKind::Permission => (
                    json!({ "outcome": { "outcome": "cancelled" } }),
                    ApprovalOutcome::PermissionCancelled,
                ),
                ApprovalResponderKind::Elicitation => (
                    json!({ "action": "cancel" }),
                    ApprovalOutcome::ElicitationCancel,
                ),
                ApprovalResponderKind::GrokAskUser { .. } => (
                    json!({ "outcome": "cancelled" }),
                    ApprovalOutcome::ElicitationCancel,
                ),
            };
            let _ = entry.responder.reply_result(wire_result).await;

            let resolved = ApprovalResolvedEvent {
                approval_id: entry.event.approval_id,
                node_id: Some(self.inner.config.node_id.clone()),
                session_id: entry.event.session_id,
                winner_device_id: None,
                resolved_at: now_rfc3339(),
                outcome,
                already_resolved: false,
            };
            let mut env = Envelope::new(
                new_msg_id(),
                "approval.resolved",
                now_rfc3339(),
                serde_json::to_value(resolved).unwrap_or_else(|_| json!({})),
            );
            env.node_id = Some(self.inner.config.node_id.clone());
            self.emit(env);
        }
    }

    pub(super) async fn register_and_emit_approval(
        &self,
        session_id: &str,
        expected_conn_id: Option<u64>,
        approval_id: String,
        event: ApprovalRequestedEvent,
        responder: RequestResponder,
        kind: ApprovalResponderKind,
    ) {
        let event_for_emit = event.clone();
        let rejected = {
            let mut map = self.inner.sessions.lock().await;
            let mut approvals = self.inner.approvals.lock().await;
            let can_register = if let Some(expected_cid) = expected_conn_id {
                map.get(session_id).is_some_and(|sess| {
                    sess.active_conn_id == Some(expected_cid)
                        && sess.live.is_some()
                        && (sess.compaction_started
                            || matches!(
                                sess.state.header.status,
                                SessionStatus::Running
                                    | SessionStatus::Connecting
                                    | SessionStatus::NeedsPermission
                            ))
                })
            } else {
                true
            };
            if !can_register {
                Some(PendingApprovalEntry {
                    event,
                    responder,
                    kind,
                })
            } else {
                if let Some(sess) = map.get_mut(session_id) {
                    match event.kind {
                        ApprovalKind::Permission => sess.state.header.has_pending_permission = true,
                        ApprovalKind::Question => sess.state.header.has_pending_question = true,
                        ApprovalKind::CrossSessionDispatch => {}
                    }
                    sess.state.header.status = SessionStatus::NeedsPermission;
                    sess.state.header.activity_state = AgentActivityState::NeedsPermission;
                    self.push_ops_and_maybe_flush(
                        sess,
                        vec![TranscriptDeltaOp::StatusUpdate {
                            status: SessionStatus::NeedsPermission,
                            activity_state: AgentActivityState::NeedsPermission,
                            detail: None,
                            last_stop_reason: None,
                        }],
                    );
                }
                approvals.insert(
                    approval_id,
                    PendingApprovalEntry {
                        event,
                        responder,
                        kind,
                    },
                );
                None
            }
        };
        if let Some(stale) = rejected {
            self.finish_cancelled_approvals(vec![stale]).await;
            return;
        }
        self.emit_approval_requested(&event_for_emit);
    }
}

pub(super) fn pick_auto_allow_option(options: &[PermissionOption]) -> Option<String> {
    options
        .iter()
        .find(|o| o.kind == "allow_always")
        .or_else(|| options.iter().find(|o| o.kind == "allow_once"))
        .or_else(|| {
            options
                .iter()
                .find(|o| !o.kind.to_lowercase().contains("reject"))
        })
        .map(|o| o.option_id.clone())
}
