//! Grok Build (`grok agent stdio` / `_x.ai/*`) provider dialect adapter (`ADR 0003 §1`).
//!
//! Isolates Grok's custom `_x.ai/ask_user_question` elicitation protocol and `_x.ai/session/*`
//! notification aliases out of vendor-neutral ACP parsing and runtime code.
//!
//! - **Upstream callers:** `crate::providers`, `crate::providers::acp::wire`, `crate::engine::approval`.
//! - **Downstream callees:** `crate::providers::acp::wire::{ElicitationRequest, ElicitationResponse}`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::providers::acp::wire::{ElicitationRequest, ElicitationResponse};

/// Grok Build follows declared ACP `mcpCapabilities.http` flags strictly.
pub const FORCE_HTTP_MCP: bool = false;

/// Vendor-specific incoming interactive question RPC emitted by Grok Build (`spec/providers/grok.yaml`).
pub const ASK_USER_QUESTION_METHOD: &str = "_x.ai/ask_user_question";

/// Vendor-specific ACP notification aliases emitted by Grok Build instead of `session/update`.
pub const SESSION_UPDATE_ALIASES: &[&str] = &["_x.ai/session/update", "_x.ai/session_notification"];

/// Returns `true` if `method` is one of Grok Build's vendor-prefixed session-update aliases.
pub fn is_session_update_method(method: &str) -> bool {
    SESSION_UPDATE_ALIASES.contains(&method)
}

/// Incoming Grok Build `_x.ai/ask_user_question` params (`spec/providers/grok.yaml`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrokAskUserQuestionParams {
    /// Upstream Grok ACP session identifier, when attached to the question prompt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Correlated tool-call identifier linking the question to an active tool execution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    /// Raw array of Grok question objects (`question`, optional `header`, `multiSelect`, `options`).
    pub questions: Vec<Value>,
}

/// Response returned to Grok Build for `_x.ai/ask_user_question` (`spec/providers/grok.yaml`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrokAskUserQuestionResult {
    /// Wire decision status (`"accepted"` or `"cancelled"`).
    pub outcome: String,
    /// Map from original question prompt text to the user's selected/typed answer string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answers: Option<BTreeMap<String, String>>,
}

/// Normalizes Grok Build's `_x.ai/ask_user_question` params into a standard [`ElicitationRequest`]
/// plus ordered question keys for encoding answers back into Grok's wire format.
pub fn normalize_grok_ask_user_question(
    params: &GrokAskUserQuestionParams,
) -> (ElicitationRequest, Vec<String>) {
    let mut properties = serde_json::Map::new();
    let mut question_keys = Vec::new();

    for raw_q in &params.questions {
        let Some(obj) = raw_q.as_object() else {
            continue;
        };
        let Some(question_text) = obj
            .get("question")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let header = obj
            .get("header")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let multi_select = obj
            .get("multiSelect")
            .or_else(|| obj.get("multi_select"))
            .and_then(Value::as_bool)
            .unwrap_or(false);

        let mut one_of = Vec::new();
        if let Some(options) = obj.get("options").and_then(Value::as_array) {
            for raw_opt in options {
                if let Some(label) = raw_opt.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    one_of.push(serde_json::json!({ "const": label, "title": label }));
                } else if let Some(opt_obj) = raw_opt.as_object() {
                    let label = opt_obj
                        .get("label")
                        .or_else(|| opt_obj.get("value"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    if let Some(label) = label {
                        let mut item = serde_json::json!({ "const": label, "title": label });
                        if let Some(desc) = opt_obj
                            .get("description")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            item["description"] = Value::String(desc.to_string());
                        }
                        one_of.push(item);
                    }
                }
            }
        }

        let mut prop = serde_json::Map::new();
        prop.insert(
            "title".to_string(),
            Value::String(question_text.to_string()),
        );
        if let Some(h) = header {
            prop.insert("description".to_string(), Value::String(h.to_string()));
        }
        if multi_select {
            prop.insert("type".to_string(), Value::String("array".to_string()));
            let mut items = serde_json::Map::new();
            items.insert("type".to_string(), Value::String("string".to_string()));
            if !one_of.is_empty() {
                items.insert("oneOf".to_string(), Value::Array(one_of));
            }
            prop.insert("items".to_string(), Value::Object(items));
        } else {
            prop.insert("type".to_string(), Value::String("string".to_string()));
            if !one_of.is_empty() {
                prop.insert("oneOf".to_string(), Value::Array(one_of));
            }
        }

        properties.insert(question_text.to_string(), Value::Object(prop));
        question_keys.push(question_text.to_string());
    }

    let req = ElicitationRequest {
        mode: "form".to_string(),
        message: String::new(),
        session_id: params.session_id.clone(),
        tool_call_id: params.tool_call_id.clone(),
        elicitation_id: params.tool_call_id.clone(),
        requested_schema: Some(serde_json::json!({
            "type": "object",
            "properties": properties,
        })),
        url: None,
        meta: Some(serde_json::json!({ "x.ai/ask_user_question": true })),
    };
    (req, question_keys)
}

/// Encodes a standard [`ElicitationResponse`] back into Grok Build's wire format.
pub fn encode_grok_ask_user_response(
    response: &ElicitationResponse,
    question_keys: &[String],
) -> GrokAskUserQuestionResult {
    if response.action != "accept" {
        return GrokAskUserQuestionResult {
            outcome: "cancelled".to_string(),
            answers: None,
        };
    }
    let mut answers = BTreeMap::new();
    if let Some(content) = &response.content {
        for key in question_keys {
            if let Some(val) = content.get(key) {
                if let Some(s) = val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    answers.insert(key.clone(), s.to_string());
                } else if let Some(arr) = val.as_array() {
                    let joined: Vec<String> = arr
                        .iter()
                        .filter_map(|item| item.as_str().map(str::trim))
                        .filter(|s| !s.is_empty())
                        .map(ToString::to_string)
                        .collect();
                    if !joined.is_empty() {
                        answers.insert(key.clone(), joined.join(", "));
                    }
                }
            }
        }
    }
    GrokAskUserQuestionResult {
        outcome: "accepted".to_string(),
        answers: Some(answers),
    }
}
