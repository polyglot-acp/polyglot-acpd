//! Protocol-boundary blocking Host Hook RPC dispatch (`ADR 0008`).
//!
//! Zero-overhead when unsubscribed: if a session did not declare a matching
//! [`HookSubscription`] in `hookSubscriptions`, evaluators return immediately
//! without allocating an invocation ID or emitting a wire frame.

use std::time::Duration;

use tokio::sync::oneshot;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::acp::ContentBlock;
use crate::hub::{
    Envelope, HookAction, HookBranchScope, HookFailurePolicy, HostHookInvokeEvent,
    HostHookResultRequest, PendingPermissionPayload, ProtocolHookEvent,
};
use crate::now_rfc3339;

use super::{new_msg_id, AcpdEngine};

/// Evaluated outcome of a `before_prompt` protocol hook.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum BeforePromptHookOutcome {
    /// Proceed with prompt dispatch, optionally replacing `prompt` and/or `blocks`.
    Continue {
        prompt: Option<String>,
        blocks: Option<Vec<ContentBlock>>,
    },
    /// Abort prompt dispatch without calling upstream `session/prompt`.
    Reject { reason: String },
}

/// Evaluated outcome of an `on_permission_request` protocol hook.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PermissionHookOutcome {
    /// Fall through to interactive `approval.requested` UI arbitration.
    Ask,
    /// Immediately approve upstream `session/request_permission`.
    Allow { option_id: Option<String> },
    /// Immediately deny/cancel upstream `session/request_permission`.
    Deny {
        option_id: Option<String>,
        reason: Option<String>,
    },
}

/// Pending oneshot entry stored while `acpd-core` awaits a `host.hook.result` reply.
pub(super) struct PendingHookEntry {
    pub(super) session_id: String,
    pub(super) responder: oneshot::Sender<HostHookResultRequest>,
}

impl AcpdEngine {
    /// Delivers an inbound `host.hook.result` envelope to its awaiting invocation waiter.
    pub(super) async fn handle_host_hook_result(
        &self,
        corr_id: String,
        req: HostHookResultRequest,
    ) {
        let pending = {
            let mut hooks = self.inner.pending_hooks.lock().await;
            match hooks.get(&req.invocation_id) {
                Some(entry) if entry.session_id != req.session_id => {
                    let expected_session = entry.session_id.clone();
                    drop(hooks);
                    warn!(
                        invocation_id = %req.invocation_id,
                        expected_session = %expected_session,
                        got_session = %req.session_id,
                        "host.hook.result session_id mismatch; keeping live waiter intact"
                    );
                    self.emit_error(
                        corr_id,
                        "hook_session_mismatch",
                        format!(
                            "hook invocation \"{}\" belongs to session \"{}\", not \"{}\"",
                            req.invocation_id, expected_session, req.session_id
                        ),
                    );
                    return;
                }
                Some(_) => hooks.remove(&req.invocation_id),
                None => None,
            }
        };
        let Some(entry) = pending else {
            debug!(
                invocation_id = %req.invocation_id,
                session_id = %req.session_id,
                "ignoring host.hook.result for unknown or already-settled invocation"
            );
            self.emit_ack(corr_id, Some("hook_already_resolved".to_string()), None);
            return;
        };
        let _ = entry.responder.send(req);
        self.emit_ack(corr_id, Some("hook_resolved".to_string()), None);
    }

    /// Cancels all in-flight hook invocations belonging to `session_id` (e.g. on delete/disconnect).
    pub(super) async fn cancel_pending_hooks_for_session(&self, session_id: &str) {
        let mut hooks = self.inner.pending_hooks.lock().await;
        hooks.retain(|_, entry| entry.session_id != session_id);
    }

    async fn invoke_host_hook(
        &self,
        invoke: HostHookInvokeEvent,
    ) -> Result<HostHookResultRequest, String> {
        let invocation_id = invoke.invocation_id.clone();
        let timeout_ms = invoke.timeout_ms;
        let (tx, rx) = oneshot::channel();
        {
            let mut hooks = self.inner.pending_hooks.lock().await;
            hooks.insert(
                invocation_id.clone(),
                PendingHookEntry {
                    session_id: invoke.session_id.clone(),
                    responder: tx,
                },
            );
        }

        let mut env = Envelope::new(
            new_msg_id(),
            "host.hook.invoke",
            now_rfc3339(),
            serde_json::to_value(&invoke).unwrap_or_else(|_| serde_json::json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        self.emit(env);

        match tokio::time::timeout(Duration::from_millis(timeout_ms), rx).await {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(_)) => {
                self.inner.pending_hooks.lock().await.remove(&invocation_id);
                Err("hook invocation cancelled before host replied".to_string())
            }
            Err(_) => {
                self.inner.pending_hooks.lock().await.remove(&invocation_id);
                Err(format!("hook timed out after {timeout_ms} ms"))
            }
        }
    }

    /// Evaluates the `before_prompt` hook if the session subscribed to it.
    pub(super) async fn evaluate_before_prompt_hook(
        &self,
        session_id: &str,
        prompt: &str,
        blocks: &[ContentBlock],
    ) -> BeforePromptHookOutcome {
        let invoke_opt = {
            let map = self.inner.sessions.lock().await;
            let Some(sess) = map.get(session_id) else {
                return BeforePromptHookOutcome::Continue {
                    prompt: None,
                    blocks: None,
                };
            };
            sess.hook_subscription_for(ProtocolHookEvent::BeforePrompt)
                .map(|sub| HostHookInvokeEvent {
                    invocation_id: format!("hk_{}", Uuid::new_v4().simple()),
                    event: ProtocolHookEvent::BeforePrompt,
                    session_id: session_id.to_string(),
                    project_id: sess.state.header.project_id.clone(),
                    workspace_path: sess.state.header.workspace_path.clone(),
                    agent_id: sess.state.header.agent_id.clone(),
                    branch_id: None,
                    branch_scope: HookBranchScope::Mainline,
                    mainline_epoch: sess.state.mainline_epoch,
                    timeout_ms: sub.resolved_timeout_ms(),
                    failure_policy: sub.failure_policy,
                    prompt: Some(prompt.to_string()),
                    blocks: blocks.to_vec(),
                    permission: None,
                })
        };

        let Some(invoke) = invoke_opt else {
            return BeforePromptHookOutcome::Continue {
                prompt: None,
                blocks: None,
            };
        };

        let failure_policy = invoke.failure_policy;
        match self.invoke_host_hook(invoke).await {
            Ok(res) => {
                if let Some(err_msg) = res.error.filter(|e| !e.trim().is_empty()) {
                    warn!(
                        session_id = %session_id,
                        failure_policy = ?failure_policy,
                        error = %err_msg,
                        "before_prompt hook returned error"
                    );
                    return match failure_policy {
                        HookFailurePolicy::FailOpen => BeforePromptHookOutcome::Continue {
                            prompt: None,
                            blocks: None,
                        },
                        HookFailurePolicy::FailClosed => BeforePromptHookOutcome::Reject {
                            reason: format!("before_prompt hook failed (fail_closed): {err_msg}"),
                        },
                    };
                }
                match res.action {
                    HookAction::Reject | HookAction::Deny => BeforePromptHookOutcome::Reject {
                        reason: res
                            .reason
                            .filter(|r| !r.trim().is_empty())
                            .unwrap_or_else(|| "Prompt rejected by lifecycle hook".to_string()),
                    },
                    HookAction::Continue | HookAction::Allow | HookAction::Ask => {
                        BeforePromptHookOutcome::Continue {
                            prompt: res.prompt,
                            blocks: res.blocks,
                        }
                    }
                }
            }
            Err(err_msg) => {
                warn!(
                    session_id = %session_id,
                    failure_policy = ?failure_policy,
                    error = %err_msg,
                    "before_prompt hook failed to settle"
                );
                match failure_policy {
                    HookFailurePolicy::FailOpen => BeforePromptHookOutcome::Continue {
                        prompt: None,
                        blocks: None,
                    },
                    HookFailurePolicy::FailClosed => BeforePromptHookOutcome::Reject {
                        reason: format!("before_prompt hook failed (fail_closed): {err_msg}"),
                    },
                }
            }
        }
    }

    /// Evaluates the `on_permission_request` hook if the session subscribed to it.
    pub(super) async fn evaluate_permission_hook(
        &self,
        session_id: &str,
        branch_id: Option<&str>,
        permission: &PendingPermissionPayload,
    ) -> PermissionHookOutcome {
        let invoke_opt = {
            let map = self.inner.sessions.lock().await;
            let Some(sess) = map.get(session_id) else {
                return PermissionHookOutcome::Ask;
            };
            sess.hook_subscription_for(ProtocolHookEvent::OnPermissionRequest)
                .map(|sub| HostHookInvokeEvent {
                    invocation_id: format!("hk_{}", Uuid::new_v4().simple()),
                    event: ProtocolHookEvent::OnPermissionRequest,
                    session_id: session_id.to_string(),
                    project_id: sess.state.header.project_id.clone(),
                    workspace_path: sess.state.header.workspace_path.clone(),
                    agent_id: sess.state.header.agent_id.clone(),
                    branch_id: branch_id.map(ToString::to_string),
                    branch_scope: if branch_id.is_some() {
                        HookBranchScope::SideBranch
                    } else {
                        HookBranchScope::Mainline
                    },
                    mainline_epoch: sess.state.mainline_epoch,
                    timeout_ms: sub.resolved_timeout_ms(),
                    failure_policy: sub.failure_policy,
                    prompt: None,
                    blocks: Vec::new(),
                    permission: Some(permission.clone()),
                })
        };

        let Some(invoke) = invoke_opt else {
            return PermissionHookOutcome::Ask;
        };

        let failure_policy = invoke.failure_policy;
        match self.invoke_host_hook(invoke).await {
            Ok(res) => {
                if let Some(err_msg) = res.error.filter(|e| !e.trim().is_empty()) {
                    warn!(
                        session_id = %session_id,
                        failure_policy = ?failure_policy,
                        error = %err_msg,
                        "on_permission_request hook returned error"
                    );
                    return match failure_policy {
                        HookFailurePolicy::FailOpen => PermissionHookOutcome::Ask,
                        HookFailurePolicy::FailClosed => PermissionHookOutcome::Deny {
                            option_id: None,
                            reason: Some(format!(
                                "on_permission_request hook failed (fail_closed): {err_msg}"
                            )),
                        },
                    };
                }
                match res.action {
                    HookAction::Allow => PermissionHookOutcome::Allow {
                        option_id: res.permission_option_id,
                    },
                    HookAction::Deny | HookAction::Reject => PermissionHookOutcome::Deny {
                        option_id: res.permission_option_id,
                        reason: res.reason,
                    },
                    HookAction::Ask | HookAction::Continue => PermissionHookOutcome::Ask,
                }
            }
            Err(err_msg) => {
                warn!(
                    session_id = %session_id,
                    failure_policy = ?failure_policy,
                    error = %err_msg,
                    "on_permission_request hook failed to settle"
                );
                match failure_policy {
                    HookFailurePolicy::FailOpen => PermissionHookOutcome::Ask,
                    HookFailurePolicy::FailClosed => PermissionHookOutcome::Deny {
                        option_id: None,
                        reason: Some(format!(
                            "on_permission_request hook failed (fail_closed): {err_msg}"
                        )),
                    },
                }
            }
        }
    }
}
