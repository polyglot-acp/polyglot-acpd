//! Cross-session delegation (`orchestration.send_to_session`) with cycle/depth guards (`TD-002a`, Layer 5).
//!
//! # Callers (upstream)
//! - `crate::runtime::AcpdEngine::handle_envelope` (`InboundCommand::SendToSession`)
//!
//! # Callees (downstream)
//! - `crate::runtime::prompt::turn` (`run_prompt_turn`)
//! - `crate::mcp::resolve_session_bypass_permissions`
//! - `crate::runtime::{inventory, child_completion}`

use std::collections::BTreeMap;

use serde_json::json;
use uuid::Uuid;

use crate::hub::{Envelope, SendToSessionRequest, TranscriptEntry};
use crate::now_rfc3339;
use crate::reducer::SessionState;
use crate::runtime::{new_msg_id, AcpdEngine, ManagedSession, QueuedPrompt};

impl AcpdEngine {
    /// Handles inbound `orchestration.send_to_session` cross-session delegation (`TD-002a`).
    pub(in crate::runtime) async fn handle_send_to_session(
        &self,
        corr_id: String,
        req: SendToSessionRequest,
    ) {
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
            let (caller_bypass, caller_mcp_servers, caller_hook_subscriptions) = if caller_is_local
            {
                match caller_sid {
                    Some(cid) => self
                        .inner
                        .sessions
                        .lock()
                        .await
                        .get(cid)
                        .map(|s| {
                            (
                                Some(s.bypass_permissions),
                                Some(s.mcp_servers.clone()),
                                Some(s.hook_subscriptions.clone()),
                            )
                        })
                        .unwrap_or((None, None, None)),
                    None => (None, None, None),
                }
            } else {
                (None, None, None)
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
            let effective_mcp_servers = req
                .mcp_servers
                .unwrap_or_else(|| caller_mcp_servers.unwrap_or_default());
            let effective_hook_subscriptions = req
                .hook_subscriptions
                .unwrap_or_else(|| caller_hook_subscriptions.unwrap_or_default());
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
            state.header.parent_session_id = caller_sid.map(str::to_string);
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
            let mut managed = ManagedSession::new(
                state,
                self.inner.config.coalesce_window_ms,
                effective_mcp_servers,
                None,
                BTreeMap::new(),
                effective_bypass,
            );
            managed.hook_subscriptions = effective_hook_subscriptions;
            managed.parent_node_id = req
                .caller_node_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            managed.notify_parent_on_complete = req.notify_parent_on_complete;
            self.inner
                .sessions
                .lock()
                .await
                .insert(sid.clone(), managed);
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
            source_node_id: req.caller_node_id,
            source_session_id: req.caller_session_id,
            source_session_title: None,
            delegation_depth: Some(depth),
            delegation_chain: req.delegation_chain,
            notify_parent_on_complete: Some(req.notify_parent_on_complete),
            is_child_completion_notification: false,
            is_compaction_auto_continue: false,
            child_completion_entry_id: None,
            config_overrides: BTreeMap::new(),
            restore_config_after_turn: BTreeMap::new(),
            created_at: now_rfc3339(),
            suppress_user_entry: false,
            before_prompt_evaluated: false,
            turn_meta: None,
        };

        enum SendToSessionAction {
            NotFound,
            Busy,
            Queued,
            DispatchNow(u64),
        }
        let dispatch_action = {
            let mut map = self.inner.sessions.lock().await;
            if !map.contains_key(&target_session_id) {
                SendToSessionAction::NotFound
            } else if let Some(gen) =
                self.reserve_turn_for_item_locked(&mut map, &target_session_id, &item)
            {
                SendToSessionAction::DispatchNow(gen)
            } else if wait_for_turn {
                SendToSessionAction::Busy
            } else {
                let sess = map.get_mut(&target_session_id).expect("checked above");
                sess.queued_prompts.push_back(item.clone());
                sess.state.header.queued_prompt_count = sess.queued_prompts.len() as u32;
                let qop = sess.queue_replace_op();
                self.push_ops_and_maybe_flush(sess, vec![qop]);
                SendToSessionAction::Queued
            }
        };
        let reserved_gen = match dispatch_action {
            SendToSessionAction::NotFound => {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{target_session_id}\" not found"),
                );
                return;
            }
            SendToSessionAction::Busy => {
                self.emit_error(
                    corr_id,
                    "session_busy",
                    format!(
                        "session \"{target_session_id}\" is busy; cannot waitForTurn right now"
                    ),
                );
                return;
            }
            SendToSessionAction::Queued => {
                self.emit_ack(corr_id, Some(target_session_id), None);
                return;
            }
            SendToSessionAction::DispatchNow(gen) => gen,
        };

        if wait_for_turn {
            tokio::spawn(async move {
                engine
                    .run_prompt_turn(sid_clone.clone(), item, reserved_gen)
                    .await;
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
                engine.run_prompt_turn(sid_clone, item, reserved_gen).await;
            });
        }
    }
}
