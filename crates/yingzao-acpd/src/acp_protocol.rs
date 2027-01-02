//! Pure ACP JSON-RPC 2.0 wire payload parsing, request builders, and response
//! extractors (zero process I/O, zero `Engine` state dependency).

use serde::Deserialize;
use serde_json::{json, Value};
use yingzao_envelope::TerminalStatus;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionOpenPayload {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub resume_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromptSendPayload {
    pub text: String,
}

pub fn parse_session_open(body: &[u8]) -> Result<SessionOpenPayload, String> {
    serde_json::from_slice::<SessionOpenPayload>(body)
        .map_err(|e| format!("invalid session.open JSON: {e}"))
}

pub fn parse_prompt_send(body: &[u8]) -> Result<PromptSendPayload, String> {
    serde_json::from_slice::<PromptSendPayload>(body)
        .map_err(|e| format!("invalid prompt.send JSON: {e}"))
}

pub fn parse_hook_resolve(body: &[u8]) -> Result<Value, String> {
    serde_json::from_slice::<Value>(body).map_err(|e| format!("invalid hook.resolve JSON: {e}"))
}

pub fn build_initialize_params() -> Value {
    json!({
        "protocolVersion": 1,
        "clientCapabilities": {},
        "clientInfo": { "name": "polyglot-yingzao", "version": "0.1.0" },
    })
}

pub fn build_session_open_request(cwd: &str, resume_id: Option<&str>) -> (&'static str, Value) {
    if let Some(rid) = resume_id {
        (
            "session/load",
            json!({ "sessionId": rid, "cwd": cwd, "mcpServers": [] }),
        )
    } else {
        ("session/new", json!({ "cwd": cwd, "mcpServers": [] }))
    }
}

pub fn build_session_prompt_params(provider_session_id: &str, text: &str) -> Value {
    json!({
        "sessionId": provider_session_id,
        "prompt": [{ "type": "text", "text": text }],
    })
}

pub struct AgentTextDelta<'a> {
    pub text: &'a str,
    pub message_id: Option<&'a str>,
}

pub fn build_permission_cancelled_result() -> Value {
    json!({ "outcome": { "outcome": "cancelled" } })
}

pub fn build_session_cancel_params(provider_session_id: &str) -> Value {
    json!({ "sessionId": provider_session_id })
}

pub fn extract_agent_text_delta<'a>(
    method: &str,
    params: Option<&'a Value>,
) -> Option<AgentTextDelta<'a>> {
    if method != "session/update" {
        return None;
    }
    let update = params?.get("update")?;
    if update.get("sessionUpdate").and_then(Value::as_str) != Some("agent_message_chunk") {
        return None;
    }
    let text = update
        .get("content")
        .and_then(|c| c.get("text"))
        .and_then(Value::as_str)?;
    if text.is_empty() {
        return None;
    }
    let message_id = update
        .get("messageId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    Some(AgentTextDelta { text, message_id })
}

pub fn extract_provider_session_id(
    result: Result<Value, String>,
    fallback_resume_id: Option<String>,
) -> Result<String, String> {
    let val =
        result.map_err(|err| format!("session open/load failed (turn not started): {err}"))?;
    val.get("sessionId")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .or(fallback_resume_id)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "provider returned empty sessionId".to_string())
}

pub fn resolve_prompt_terminal(result: &Result<Value, String>, cancelled: bool) -> TerminalStatus {
    match (result, cancelled) {
        (_, true) => TerminalStatus::Cancelled,
        (Ok(val), false) => match val.get("stopReason").and_then(Value::as_str) {
            Some("cancelled") => TerminalStatus::Cancelled,
            _ => TerminalStatus::Completed,
        },
        (Err(_), false) => TerminalStatus::Failed,
    }
}
