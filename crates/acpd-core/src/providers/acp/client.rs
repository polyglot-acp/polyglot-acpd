//! Typed ACP v1 + Polyglot extensions client backed by [`JsonRpcPeer`].

use serde_json::{json, Value};

use crate::acp::{
    parse_goal_snapshot, ContentBlock, GoalControlResult, InitializeResult, SessionNewResult,
    SessionPromptResult, SetConfigOptionResult,
};
use crate::error::{AcpdError, Result};
use crate::transport::JsonRpcPeer;
use crate::ACP_PROTOCOL_VERSION;

/// Outcome returned by native mid-turn steering (`_session/steering` or custom steer RPC).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SteerOutcome {
    /// Prompt was natively injected into the active running turn.
    Injected,
    /// Session was already idle (opt-in `idleBehavior: "promptRequired"`); caller should send a standard `session/prompt`.
    PromptRequired,
    /// Adapter started a new turn directly from the steering prompt (legacy behavior).
    StartedNewTurn,
    /// Adapter accepted the RPC but rejected the steer payload (`outcome: "failed"`).
    Failed,
    /// Server replied `-32601 Method not found`; caller should try fallback method or Tier-2 graceful interrupt.
    UnsupportedMethod,
}

/// Typed client speaking ACP v1 + Polyglot extension RPCs over a [`JsonRpcPeer`].
#[derive(Clone)]
pub struct AcpClient {
    peer: JsonRpcPeer,
}

impl AcpClient {
    pub fn new(peer: JsonRpcPeer) -> Self {
        Self { peer }
    }

    pub fn peer(&self) -> &JsonRpcPeer {
        &self.peer
    }

    /// Performs ACP capability negotiation (`initialize`).
    pub async fn initialize(
        &self,
        client_name: &str,
        client_version: &str,
        client_meta: Option<Value>,
    ) -> Result<InitializeResult> {
        let mut caps = json!({
            "elicitation": { "form": {}, "url": {} },
            "session": { "compaction": {} },
            "subagents": {}
        });
        if let Some(meta) = client_meta {
            if !meta.is_null() {
                caps["_meta"] = meta;
            }
        }
        let raw = self
            .peer
            .send_request(
                "initialize",
                Some(json!({
                    "protocolVersion": ACP_PROTOCOL_VERSION,
                    "clientCapabilities": caps,
                    "clientInfo": {
                        "name": client_name,
                        "version": client_version,
                        "title": "Polyglot",
                    }
                })),
            )
            .await?;
        Ok(serde_json::from_value(raw)?)
    }

    /// Requests native upstream session compaction (`session/compact` or vendor method, `ADR 0004`).
    pub async fn compact_session(
        &self,
        method: &str,
        session_id: &str,
        instructions: Option<&str>,
    ) -> Result<Value> {
        let mut params = json!({ "sessionId": session_id });
        if let Some(instr) = instructions.map(str::trim).filter(|s| !s.is_empty()) {
            params["instructions"] = Value::String(instr.to_string());
        }
        self.peer.send_request(method, Some(params)).await
    }

    /// Triggers an agent-offered authentication method (`authenticate`).
    pub async fn authenticate(&self, method_id: &str, meta: Option<Value>) -> Result<()> {
        let mut params = json!({ "methodId": method_id });
        if let Some(m) = meta {
            params["_meta"] = m;
        }
        let _ = self.peer.send_request("authenticate", Some(params)).await?;
        Ok(())
    }

    /// Signs out of the current agent account (`logout`).
    pub async fn logout(&self) -> Result<()> {
        let _ = self.peer.send_request("logout", Some(json!({}))).await?;
        Ok(())
    }

    /// Starts a new session (`session/new`).
    pub async fn new_session(
        &self,
        cwd: &str,
        mcp_servers: Vec<Value>,
        system_prompt: Option<Value>,
    ) -> Result<SessionNewResult> {
        let mut params = json!({
            "cwd": cwd,
            "mcpServers": mcp_servers,
        });
        let has_system_prompt = system_prompt.is_some();
        if let Some(sp) = system_prompt {
            params["systemPrompt"] = sp;
        }
        let raw = match self.peer.send_request("session/new", Some(params)).await {
            Ok(raw) => raw,
            Err(crate::error::AcpdError::Rpc { .. }) if has_system_prompt => {
                // Retry gracefully without systemPrompt if a strict agent rejects the extension field.
                self.peer
                    .send_request(
                        "session/new",
                        Some(json!({
                            "cwd": cwd,
                            "mcpServers": mcp_servers,
                        })),
                    )
                    .await?
            }
            Err(err) => return Err(err),
        };
        Ok(serde_json::from_value(raw)?)
    }

    /// Resumes an existing session without history replay (`session/resume`).
    pub async fn resume_session(
        &self,
        session_id: &str,
        cwd: &str,
        mcp_servers: Vec<Value>,
    ) -> Result<SessionNewResult> {
        let raw = self
            .peer
            .send_request(
                "session/resume",
                Some(json!({
                    "sessionId": session_id,
                    "cwd": cwd,
                    "mcpServers": mcp_servers,
                })),
            )
            .await?;
        let mut res: SessionNewResult = serde_json::from_value(raw)?;
        if res.session_id.is_empty() {
            res.session_id = session_id.to_string();
        }
        Ok(res)
    }

    /// Loads an existing session with history replay (`session/load`).
    pub async fn load_session(
        &self,
        session_id: &str,
        cwd: &str,
        mcp_servers: Vec<Value>,
    ) -> Result<SessionNewResult> {
        let raw = self
            .peer
            .send_request(
                "session/load",
                Some(json!({
                    "sessionId": session_id,
                    "cwd": cwd,
                    "mcpServers": mcp_servers,
                })),
            )
            .await?;
        let mut res: SessionNewResult = serde_json::from_value(raw)?;
        if res.session_id.is_empty() {
            res.session_id = session_id.to_string();
        }
        Ok(res)
    }

    /// Forks an existing session on the agent side (`session/fork`).
    pub async fn fork_session(
        &self,
        session_id: &str,
        cwd: &str,
        mcp_servers: Vec<Value>,
    ) -> Result<SessionNewResult> {
        let raw = self
            .peer
            .send_request(
                "session/fork",
                Some(json!({
                    "sessionId": session_id,
                    "cwd": cwd,
                    "mcpServers": mcp_servers,
                })),
            )
            .await?;
        Ok(serde_json::from_value(raw)?)
    }

    /// Closes a session cleanly on the agent side (`session/close`).
    pub async fn close_session(&self, session_id: &str) -> Result<()> {
        let _ = self
            .peer
            .send_request("session/close", Some(json!({ "sessionId": session_id })))
            .await?;
        Ok(())
    }

    /// Deletes a session from agent-side history (`session/delete`, stabilized ACP v1).
    pub async fn delete_session(&self, session_id: &str) -> Result<()> {
        let _ = self
            .peer
            .send_request("session/delete", Some(json!({ "sessionId": session_id })))
            .await?;
        Ok(())
    }

    /// Executes capability-driven terminal disposal (`session/close` followed by `session/delete`
    /// when advertised) so Polyglot can take over sole long-term storage custody (ADR 0007).
    pub async fn dispose_session(
        &self,
        session_id: &str,
        supports_close: bool,
        supports_delete: bool,
    ) -> (bool, crate::hub::BranchDisposalOutcome) {
        let closed = if supports_close {
            self.close_session(session_id).await.is_ok()
        } else {
            false
        };
        if !supports_delete {
            let outcome = if closed {
                crate::hub::BranchDisposalOutcome::ClosedOnly
            } else {
                crate::hub::BranchDisposalOutcome::SkippedUnsupported
            };
            return (closed, outcome);
        }
        match self.delete_session(session_id).await {
            Ok(()) => (closed, crate::hub::BranchDisposalOutcome::Deleted),
            Err(_) => (closed, crate::hub::BranchDisposalOutcome::Failed),
        }
    }

    /// Sends a prompt turn (`session/prompt`).
    pub async fn prompt(
        &self,
        session_id: &str,
        prompt: Vec<ContentBlock>,
    ) -> Result<SessionPromptResult> {
        let raw = self
            .peer
            .send_request(
                "session/prompt",
                Some(json!({
                    "sessionId": session_id,
                    "prompt": prompt,
                })),
            )
            .await?;
        Ok(serde_json::from_value(raw)?)
    }

    /// Requests cooperative cancellation (`session/cancel` notification).
    pub async fn cancel(&self, session_id: &str) -> Result<()> {
        self.peer
            .send_notification("session/cancel", Some(json!({ "sessionId": session_id })))
            .await
    }

    /// Sends a native mid-turn steering prompt (`_session/steering` with
    /// `_meta.steering.idleBehavior: "promptRequired"`, or a custom `steerMethod`).
    pub async fn steer_prompt(
        &self,
        session_id: &str,
        prompt: Vec<ContentBlock>,
        method: &str,
    ) -> Result<SteerOutcome> {
        let method = if method.trim().is_empty() {
            "_session/steering"
        } else {
            method.trim()
        };
        let mut params = json!({
            "sessionId": session_id,
            "prompt": prompt,
        });
        if method == "_session/steering" {
            params["_meta"] = json!({
                "steering": {
                    "idleBehavior": "promptRequired"
                }
            });
        }
        match self.peer.send_request(method, Some(params)).await {
            Ok(raw) => {
                let outcome_str = raw
                    .get("outcome")
                    .and_then(Value::as_str)
                    .map(|s| s.trim().to_ascii_lowercase());
                match outcome_str.as_deref() {
                    Some("injected") | None => Ok(SteerOutcome::Injected),
                    Some("promptrequired") | Some("prompt_required") => {
                        Ok(SteerOutcome::PromptRequired)
                    }
                    Some("startednewturn") | Some("started_new_turn") => {
                        Ok(SteerOutcome::StartedNewTurn)
                    }
                    Some("failed") => Ok(SteerOutcome::Failed),
                    Some(_) => Ok(SteerOutcome::Injected),
                }
            }
            Err(err) if err.is_method_not_found() => Ok(SteerOutcome::UnsupportedMethod),
            Err(err) => Err(err),
        }
    }

    /// Updates a session configuration option (`session/set_config_option`).
    pub async fn set_config_option(
        &self,
        session_id: &str,
        config_id: &str,
        value: &str,
    ) -> Result<SetConfigOptionResult> {
        let raw = self
            .peer
            .send_request(
                "session/set_config_option",
                Some(json!({
                    "sessionId": session_id,
                    "configId": config_id,
                    "value": value,
                })),
            )
            .await?;
        Ok(serde_json::from_value(raw)?)
    }

    /// Sets the model via legacy `session/set_model`.
    pub async fn set_model(&self, session_id: &str, model_id: &str) -> Result<()> {
        let _ = self
            .peer
            .send_request(
                "session/set_model",
                Some(json!({ "sessionId": session_id, "modelId": model_id })),
            )
            .await?;
        Ok(())
    }

    /// Sets execution mode via `session/set_mode`.
    pub async fn set_mode(&self, session_id: &str, mode_id: &str) -> Result<()> {
        let _ = self
            .peer
            .send_request(
                "session/set_mode",
                Some(json!({ "sessionId": session_id, "modeId": mode_id })),
            )
            .await?;
        Ok(())
    }

    /// Sends a structured goal control action via `_session/goal`, falling back cleanly to
    /// `_codex/session/goal_control` on `-32601 Method not found`.
    pub async fn control_goal(
        &self,
        session_id: &str,
        action: &str,
        objective: Option<&str>,
        token_budget: Option<u64>,
    ) -> Result<GoalControlResult> {
        self.control_goal_with_methods(session_id, action, objective, token_budget, &[])
            .await
    }

    /// Sends a structured goal control action using an ordered list of provider-declared RPC
    /// methods (from `ProviderManifest::goal_control_methods`), advancing on `-32601 Method not found`.
    pub async fn control_goal_with_methods(
        &self,
        session_id: &str,
        action: &str,
        objective: Option<&str>,
        token_budget: Option<u64>,
        methods: &[&str],
    ) -> Result<GoalControlResult> {
        let mut params = json!({
            "sessionId": session_id,
            "action": action,
        });
        if let Some(obj) = objective {
            params["objective"] = Value::String(obj.to_string());
        }
        if let Some(budget) = token_budget {
            params["tokenBudget"] = json!(budget);
        }
        let candidates = if methods.is_empty() {
            crate::providers::DEFAULT_GOAL_CONTROL_METHODS
        } else {
            methods
        };
        let mut last_err = None;
        let mut raw_opt = None;
        for method in candidates {
            match self.peer.send_request(method, Some(params.clone())).await {
                Ok(v) => {
                    raw_opt = Some(v);
                    break;
                }
                Err(err) if err.is_method_not_found() => {
                    last_err = Some(err);
                }
                Err(err) => return Err(err),
            }
        }
        let raw = match raw_opt {
            Some(v) => v,
            None => {
                return Err(last_err.unwrap_or_else(|| {
                    AcpdError::Protocol("no goal control RPC methods configured".to_string())
                }));
            }
        };
        let has_snapshot = raw.get("goal").is_some_and(Value::is_object)
            || raw.get("status").is_some()
            || raw.get("state").is_some();
        Ok(GoalControlResult {
            accepted: true,
            snapshot: has_snapshot.then(|| parse_goal_snapshot(&raw)),
        })
    }

    /// Sends an arbitrary provider-specific ACP extension RPC (e.g. `_x.ai/billing`).
    pub async fn send_extension_request(&self, method: &str, params: Value) -> Result<Value> {
        self.peer.send_request(method, Some(params)).await
    }

    /// Closes the underlying JSON-RPC peer.
    pub async fn close(&self) {
        self.peer.close().await;
    }
}
