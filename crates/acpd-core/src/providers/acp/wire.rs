//! Bottom-contract ACP v1 + Polyglot extension wire types (`spec/acp-extensions.schema.json`).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Standard JSON-RPC 2.0 and ACP error codes.
pub mod error_codes {
    pub const PARSE_ERROR: i64 = -32700;
    pub const INVALID_REQUEST: i64 = -32600;
    pub const METHOD_NOT_FOUND: i64 = -32601;
    pub const INVALID_PARAMS: i64 = -32602;
    pub const INTERNAL_ERROR: i64 = -32603;
    pub const AUTH_REQUIRED: i64 = -32000;
    pub const RESOURCE_NOT_FOUND: i64 = -32002;
}

/// JSON-RPC 2.0 request/response identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum JsonRpcId {
    Int(i64),
    String(String),
}

/// JSON-RPC 2.0 error object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

/// Raw JSON-RPC 2.0 wire frame over stdio NDJSON.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcFrame {
    pub jsonrpc: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<JsonRpcId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

impl JsonRpcFrame {
    /// Returns `true` when this frame is a JSON-RPC notification (method without id).
    pub fn is_notification(&self) -> bool {
        self.method.is_some() && self.id.is_none()
    }

    /// Returns `true` when this frame is an incoming JSON-RPC request (method and id).
    pub fn is_request(&self) -> bool {
        self.method.is_some() && self.id.is_some()
    }

    /// Returns `true` when this frame is a JSON-RPC response (id without method).
    pub fn is_response(&self) -> bool {
        self.method.is_none() && self.id.is_some()
    }
}

/// Agent identification returned from `initialize`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentInfo {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

/// Authentication method offered by an agent.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuthMethod {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
}

/// Prompt input modalities advertised by an agent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptCapabilities {
    #[serde(default)]
    pub image: bool,
    #[serde(default)]
    pub audio: bool,
    #[serde(default)]
    pub embedded_context: bool,
}

/// MCP transport capabilities advertised by an agent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpCapabilities {
    #[serde(default)]
    pub http: bool,
    #[serde(default)]
    pub sse: bool,
    #[serde(default)]
    pub acp: bool,
}

/// Result returned from `initialize`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeResult {
    pub protocol_version: u32,
    #[serde(default)]
    pub agent_capabilities: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_info: Option<AgentInfo>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub auth_methods: Vec<AuthMethod>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
}

impl InitializeResult {
    /// Resolves agent version from `agentInfo.version` or `_meta.agentVersion`.
    pub fn resolved_version(&self) -> Option<&str> {
        if let Some(version) = self
            .agent_info
            .as_ref()
            .and_then(|info| info.version.as_deref())
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            return Some(version);
        }
        self.meta
            .as_ref()
            .and_then(|m| m.get("agentVersion"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
    }

    pub fn supports_load_session(&self) -> bool {
        self.agent_capabilities
            .get("loadSession")
            .or_else(|| self.agent_capabilities.get("load_session"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
            || self.has_session_capability("load")
    }

    pub fn has_session_capability(&self, key: &str) -> bool {
        self.agent_capabilities
            .get("sessionCapabilities")
            .or_else(|| self.agent_capabilities.get("session_capabilities"))
            .and_then(|v| v.get(key))
            .is_some_and(|v| !v.is_null() && v.as_bool() != Some(false))
    }

    /// Returns `true` when the agent advertises `sessionCapabilities.close`.
    pub fn supports_close_session(&self) -> bool {
        self.has_session_capability("close")
    }

    /// Returns `true` when the agent advertises `sessionCapabilities.delete`.
    pub fn supports_delete_session(&self) -> bool {
        self.has_session_capability("delete")
    }

    /// Returns `true` when the agent advertises `sessionCapabilities.fork`.
    pub fn supports_fork_session(&self) -> bool {
        self.has_session_capability("fork")
    }

    /// Returns `true` when the agent advertises `sessionCapabilities.resume`.
    pub fn supports_resume_session(&self) -> bool {
        self.has_session_capability("resume")
    }

    /// Returns `true` when the agent advertises standard ACP `subagents` session support.
    pub fn supports_subagents(&self) -> bool {
        self.agent_capabilities
            .get("subagents")
            .is_some_and(|v| !v.is_null() && v.as_bool() != Some(false))
            || self.has_session_capability("subagents")
    }

    pub fn supports_logout(&self) -> bool {
        self.agent_capabilities
            .get("auth")
            .and_then(|v| v.get("logout"))
            .is_some_and(|v| !v.is_null() && v.as_bool() != Some(false))
    }

    /// Returns `true` when the agent advertises `_meta.cancelRewind == true`
    /// (meaning `session/cancel` may roll back the in-progress turn's history).
    pub fn supports_cancel_rewind(&self) -> bool {
        let check = |meta: &Value| {
            meta.get("cancelRewind")
                .or_else(|| meta.get("cancel_rewind"))
                .and_then(Value::as_bool)
                == Some(true)
        };
        self.meta.as_ref().is_some_and(check)
            || self.agent_capabilities.get("_meta").is_some_and(check)
    }

    /// Resolves the native mid-turn steering RPC method advertised during `initialize`.
    ///
    /// Priority order (ADR-0002):
    /// 1. Top-level `_meta.steering.supported == true` (pre-standard `_session/steering` used by
    ///    `codex-acp` v2.13+ and `claude-agent-acp`)
    /// 2. `agentCapabilities._meta.steering.supported == true`
    /// 3. `agentCapabilities.sessionCapabilities.{steer, midTurnSteer, mid_turn_steer}` or
    ///    `agentCapabilities.sessionCapabilities._meta.{steer, midTurnSteer}`
    /// 4. `agentCapabilities._meta.{steer, supportsSteer, midTurnSteer}`
    pub fn resolved_steer_method(&self) -> Option<String> {
        let extract_steering_meta = |meta: &Value| -> Option<String> {
            let steering = meta.get("steering")?;
            if steering.as_bool() == Some(true) {
                return Some("_session/steering".to_string());
            }
            if let Some(obj) = steering.as_object() {
                if let Some(m) = obj
                    .get("method")
                    .or_else(|| obj.get("rpcMethod"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    return Some(m.to_string());
                }
                if obj.get("supported").and_then(Value::as_bool) == Some(true) {
                    return Some("_session/steering".to_string());
                }
            }
            None
        };

        if let Some(meta) = &self.meta {
            if let Some(method) = extract_steering_meta(meta) {
                return Some(method);
            }
        }
        if let Some(cap_meta) = self.agent_capabilities.get("_meta") {
            if let Some(method) = extract_steering_meta(cap_meta) {
                return Some(method);
            }
        }

        let extract_steer_cap = |val: &Value| -> Option<String> {
            if val.is_null() || val.as_bool() == Some(false) {
                return None;
            }
            if let Some(s) = val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                return Some(s.to_string());
            }
            if let Some(obj) = val.as_object() {
                if obj.get("supported").and_then(Value::as_bool) == Some(false) {
                    return None;
                }
                if let Some(m) = obj
                    .get("method")
                    .or_else(|| obj.get("rpcMethod"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    return Some(m.to_string());
                }
                return Some("_session/steering".to_string());
            }
            if val.as_bool() == Some(true) {
                return Some("_session/steering".to_string());
            }
            None
        };

        if let Some(sc) = self
            .agent_capabilities
            .get("sessionCapabilities")
            .or_else(|| self.agent_capabilities.get("session_capabilities"))
        {
            for key in ["steer", "midTurnSteer", "mid_turn_steer"] {
                if let Some(val) = sc.get(key) {
                    if let Some(method) = extract_steer_cap(val) {
                        return Some(method);
                    }
                }
            }
            if let Some(sc_meta) = sc.get("_meta") {
                for key in ["steer", "midTurnSteer", "steering"] {
                    if let Some(val) = sc_meta.get(key) {
                        if let Some(method) = extract_steer_cap(val) {
                            return Some(method);
                        }
                    }
                }
            }
        }

        if let Some(cap_meta) = self.agent_capabilities.get("_meta") {
            for key in ["steer", "supportsSteer", "midTurnSteer"] {
                if let Some(val) = cap_meta.get(key) {
                    if let Some(method) = extract_steer_cap(val) {
                        return Some(method);
                    }
                }
            }
        }

        None
    }

    /// Whether the agent advertised native mid-turn steering during `initialize`.
    pub fn supports_native_steer(&self) -> bool {
        self.resolved_steer_method().is_some()
    }

    /// Resolves a native ACP session compaction RPC method advertised during `initialize` (`ADR 0004`).
    pub fn resolved_compact_method(&self) -> Option<String> {
        let extract = |val: &Value| -> Option<String> {
            if val.is_null() || val.as_bool() == Some(false) {
                return None;
            }
            if let Some(s) = val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                return Some(s.to_string());
            }
            if let Some(obj) = val.as_object() {
                if obj.get("supported").and_then(Value::as_bool) == Some(false) {
                    return None;
                }
                if let Some(m) = obj
                    .get("method")
                    .or_else(|| obj.get("rpcMethod"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    return Some(m.to_string());
                }
                return Some("session/compact".to_string());
            }
            if val.as_bool() == Some(true) {
                return Some("session/compact".to_string());
            }
            None
        };
        if let Some(sc) = self
            .agent_capabilities
            .get("sessionCapabilities")
            .or_else(|| self.agent_capabilities.get("session_capabilities"))
        {
            for key in ["compact", "compaction"] {
                if let Some(val) = sc.get(key) {
                    if let Some(m) = extract(val) {
                        return Some(m);
                    }
                }
            }
        }
        for meta in [self.agent_capabilities.get("_meta"), self.meta.as_ref()]
            .into_iter()
            .flatten()
        {
            for key in ["compact", "compaction"] {
                if let Some(val) = meta.get(key) {
                    if let Some(m) = extract(val) {
                        return Some(m);
                    }
                }
            }
        }
        None
    }

    pub fn prompt_capabilities(&self) -> PromptCapabilities {
        self.agent_capabilities
            .get("promptCapabilities")
            .or_else(|| self.agent_capabilities.get("prompt_capabilities"))
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default()
    }

    pub fn supports_http_mcp(&self) -> bool {
        self.agent_capabilities
            .get("mcpCapabilities")
            .or_else(|| self.agent_capabilities.get("mcp_capabilities"))
            .and_then(|v| v.get("http"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }
}

/// Result returned from `session/new`, `session/resume`, `session/load`, or `session/fork`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionNewResult {
    #[serde(default)]
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modes: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub config_options: Vec<ConfigOption>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
}

impl SessionNewResult {
    /// Extracts the account/subscription tier label from `_meta` using standard lookup paths.
    pub fn tier_name(&self) -> Option<String> {
        let default_paths = ["antigravity.tier.name", "tier.name", "tier"];
        self.extract_tier_from_paths(default_paths.iter().copied())
    }

    /// Extracts the account/subscription tier label from `_meta` using explicit manifest-declared
    /// dotted lookup paths.
    pub fn tier_name_with_paths(&self, paths: &[String]) -> Option<String> {
        self.extract_tier_from_paths(paths.iter().map(String::as_str))
    }

    fn extract_tier_from_paths<'a>(&self, paths: impl Iterator<Item = &'a str>) -> Option<String> {
        let meta = self.meta.as_ref()?;
        for path in paths {
            let mut cur = meta;
            let mut found = true;
            for seg in path.split('.') {
                match cur.get(seg) {
                    Some(next) => cur = next,
                    None => {
                        found = false;
                        break;
                    }
                }
            }
            if found {
                if let Some(s) = cur.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    return Some(s.to_string());
                }
            }
        }
        None
    }
}

/// Result returned from `session/prompt`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionPromptResult {
    #[serde(default)]
    pub stop_reason: StopReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<TokenUsage>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
}

/// Result returned from `session/set_config_option`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetConfigOptionResult {
    #[serde(default)]
    pub config_options: Vec<ConfigOption>,
}

/// Result returned from `_session/goal` or `_codex/session/goal_control`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GoalControlResult {
    pub accepted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<GoalSnapshot>,
}

/// Single background activity reference reported in ACP v2 `state_update.background`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpBackgroundWorkItem {
    pub kind: String,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

/// Lifecycle status of an ACP session compaction milestone (`compaction_update`, `ADR 0004`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompactionStatus {
    /// Compaction is currently summarizing earlier transcript turns.
    InProgress,
    /// Compaction finished cleanly and reduced active context.
    #[default]
    Completed,
    /// Compaction failed; active session remains usable.
    Failed,
    /// Compaction was cancelled before completion.
    Cancelled,
}

impl CompactionStatus {
    pub fn from_wire(raw: Option<&str>) -> Option<Self> {
        let normalized = raw
            .map(str::trim)
            .filter(|s| !s.is_empty())?
            .to_ascii_lowercase();
        match normalized.as_str() {
            "in_progress" | "inprogress" | "running" | "started" | "starting" => {
                Some(Self::InProgress)
            }
            "completed" | "complete" | "done" | "finished" | "succeeded" => Some(Self::Completed),
            "failed" | "error" => Some(Self::Failed),
            "cancelled" | "canceled" => Some(Self::Cancelled),
            _ => None,
        }
    }
}

/// Extracts retained summary text from official ACP `ContentBlock[]`, single `ContentBlock`,
/// or legacy string payloads (`ADR 0004 v2`).
pub(crate) fn extract_compaction_summary_value(val: &Value, trim_output: bool) -> Option<String> {
    fn block_text(v: &Value) -> Option<&str> {
        if let Some(s) = v.as_str() {
            return Some(s);
        }
        let obj = v.as_object()?;
        if let Some(s) = obj.get("text").and_then(Value::as_str) {
            return Some(s);
        }
        if let Some(inner) = obj.get("content") {
            return block_text(inner);
        }
        None
    }

    let raw = match val {
        Value::String(s) => s.clone(),
        Value::Object(_) => block_text(val)?.to_string(),
        Value::Array(items) => {
            let parts: Vec<&str> = items
                .iter()
                .filter_map(block_text)
                .filter(|s| !s.is_empty())
                .collect();
            if parts.is_empty() {
                return None;
            }
            parts.join("\n")
        }
        _ => return None,
    };

    if trim_output {
        let trimmed = raw.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_string())
    } else {
        (!raw.is_empty()).then_some(raw)
    }
}

/// Origin trigger of a session compaction event (`ADR 0004`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompactionTrigger {
    /// Explicit user or host-requested compaction (`session.compact` / `/compact`).
    Manual,
    /// Automatic compaction triggered by provider ceiling or Polyglot post-turn budget.
    Auto,
    /// Idle prompt-cache pre-expiry compaction.
    Idle,
    /// Upstream did not specify the trigger origin.
    #[default]
    Unknown,
}

impl CompactionTrigger {
    pub fn from_wire(raw: Option<&str>) -> Self {
        match raw
            .map(str::trim)
            .unwrap_or("")
            .to_ascii_lowercase()
            .as_str()
        {
            "manual" | "user" | "command" => Self::Manual,
            "auto" | "automatic" | "threshold" | "post_turn" => Self::Auto,
            "idle" | "cache_expiry" => Self::Idle,
            _ => Self::Unknown,
        }
    }
}

/// Typed normalized ACP `session/update` variant (including Antigravity, Codex AIR, and Grok Build extensions).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "updateKind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum ParsedSessionUpdate {
    AvailableCommandsUpdate {
        commands: Vec<AvailableCommand>,
    },
    UsageUpdate {
        used: u64,
        size: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_usage: Option<TokenUsage>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cost_amount: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cost_currency: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        effective_limit: Option<u64>,
    },
    CompactionUpdate {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compaction_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<CompactionStatus>,
        #[serde(default)]
        trigger: CompactionTrigger,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tokens_before: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tokens_after: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    CompactionSummaryChunk {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compaction_id: Option<String>,
        text: String,
    },
    SessionInfoUpdate {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        thread_status: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        goal: Option<GoalSnapshot>,
    },
    AgentThoughtChunk {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subagent_id: Option<String>,
    },
    AgentMessageChunk {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        phase: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subagent_id: Option<String>,
    },
    ToolCall {
        tool_call_id: String,
        title: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<String>,
        status: ToolCallStatus,
        #[serde(default)]
        locations: Vec<ToolCallLocation>,
        #[serde(default)]
        content: Vec<ToolCallContent>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        raw_input: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        raw_output: Option<Value>,
        #[serde(default)]
        is_background_meta: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subagent_id: Option<String>,
    },
    ToolCallUpdate {
        tool_call_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<ToolCallStatus>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        locations: Option<Vec<ToolCallLocation>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        content: Option<Vec<ToolCallContent>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        raw_input: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        raw_output: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        terminal_meta_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        terminal_output_delta: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        terminal_exit_code: Option<i32>,
        #[serde(default)]
        is_background_meta: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subagent_id: Option<String>,
    },
    StateUpdate {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        state: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        background: Option<Vec<AcpBackgroundWorkItem>>,
    },
    Plan {
        entries: Vec<PlanEntry>,
    },
    ConfigOptionUpdate {
        config_options: Vec<ConfigOption>,
    },
    CurrentModeUpdate {
        current_mode_id: String,
    },
    GoalUpdate {
        goal: GoalSnapshot,
    },
    /// Standard ACP Subagent Sessions upsert notification (`subagent_update`, `PLG-24`).
    SubagentUpdate {
        session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        state: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
    },
    /// Standard ACP inter-session directed message upsert (`session_message`, `PLG-24`).
    SessionMessage {
        message_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sender_session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        recipient_session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_tool_call_id: Option<String>,
        #[serde(default)]
        text: String,
    },
    /// Standard ACP inter-session directed message streaming chunk (`session_message_chunk`, `PLG-24`).
    SessionMessageChunk {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message_id: Option<String>,
        text: String,
    },
    SubagentActivity {
        subagent_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        is_active: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tokens_used: Option<u64>,
    },
    TurnCompleted {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prompt_id: Option<String>,
        stop_reason: StopReason,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        elapsed_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<TokenUsage>,
    },
    Unknown {
        update_type: String,
        raw: Value,
    },
}

impl ParsedSessionUpdate {
    /// Returns the subagent identifier attributed to this update, if any (`PLG-24` / `PLG-25`).
    pub fn subagent_id(&self) -> Option<&str> {
        match self {
            Self::AgentThoughtChunk { subagent_id, .. }
            | Self::AgentMessageChunk { subagent_id, .. }
            | Self::ToolCall { subagent_id, .. }
            | Self::ToolCallUpdate { subagent_id, .. } => subagent_id.as_deref(),
            Self::SubagentUpdate { session_id, .. } => Some(session_id.as_str()),
            Self::SubagentActivity { subagent_id, .. } => Some(subagent_id.as_str()),
            _ => None,
        }
    }

    /// Stamps a normalized child subagent identifier onto content/tool updates routed from an
    /// isolated ACP child `sessionId` (`PLG-24`).
    pub fn attach_child_subagent_id(&mut self, child_session_id: &str) {
        match self {
            Self::AgentThoughtChunk { subagent_id, .. }
            | Self::AgentMessageChunk { subagent_id, .. } => {
                *subagent_id = Some(child_session_id.to_string());
            }
            Self::ToolCall {
                subagent_id,
                is_background_meta,
                ..
            }
            | Self::ToolCallUpdate {
                subagent_id,
                is_background_meta,
                ..
            } => {
                *subagent_id = Some(child_session_id.to_string());
                *is_background_meta = true;
            }
            _ => {}
        }
    }
}

/// Parses a `GoalSnapshot` from either camelCase (`jetbrains.air.goal`) or snake_case (`_x.ai` `goal_updated`).
pub fn parse_goal_snapshot(val: &Value) -> GoalSnapshot {
    let target = val.get("goal").filter(|g| g.is_object()).unwrap_or(val);
    let raw_status = target
        .get("status")
        .or_else(|| target.get("state"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let status = GoalStatus::from_wire(raw_status);

    let objective = target
        .get("objective")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let token_budget = target
        .get("tokenBudget")
        .or_else(|| target.get("token_budget"))
        .and_then(Value::as_u64);
    let tokens_used = target
        .get("tokensUsed")
        .or_else(|| target.get("tokens_used"))
        .and_then(Value::as_u64);
    let time_budget_seconds = target
        .get("timeBudgetSeconds")
        .or_else(|| target.get("time_budget_seconds"))
        .and_then(Value::as_u64);
    let time_used_seconds = target
        .get("timeUsedSeconds")
        .or_else(|| target.get("time_used_seconds"))
        .and_then(Value::as_u64)
        .or_else(|| {
            target
                .get("elapsedMs")
                .or_else(|| target.get("elapsed_ms"))
                .and_then(Value::as_u64)
                .map(|ms| (ms + 500) / 1000)
        });

    let reason = target
        .get("reason")
        .or_else(|| target.get("pauseMessage"))
        .or_else(|| target.get("pause_message"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let planning_flag = target
        .get("planning")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let phase = if planning_flag {
        Some("planning".to_string())
    } else {
        target
            .get("phase")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
    };

    let active_subagent = target
        .get("activeSubagent")
        .or_else(|| target.get("active_subagent"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let worker_rounds = target
        .get("workerRounds")
        .or_else(|| target.get("total_worker_rounds"))
        .and_then(Value::as_u64)
        .map(|v| v as u32);
    let verify_rounds = target
        .get("verifyRounds")
        .or_else(|| target.get("total_verify_rounds"))
        .and_then(Value::as_u64)
        .map(|v| v as u32);
    let last_event = target
        .get("lastEvent")
        .or_else(|| target.get("last_event"))
        .and_then(Value::as_str)
        .map(ToString::to_string);

    GoalSnapshot {
        status,
        objective,
        token_budget,
        tokens_used,
        time_budget_seconds,
        time_used_seconds,
        reason,
        phase,
        active_subagent,
        worker_rounds,
        verify_rounds,
        last_event,
    }
}

/// Parses an ACP `session/update` `update` JSON object into a strongly typed [`ParsedSessionUpdate`].
pub fn parse_session_update(update: &Value) -> ParsedSessionUpdate {
    let kind = update
        .get("sessionUpdate")
        .and_then(Value::as_str)
        .unwrap_or("unknown");

    match kind {
        "available_commands_update" => {
            let commands = update
                .get("availableCommands")
                .or_else(|| update.get("commands"))
                .and_then(|v| serde_json::from_value::<Vec<AvailableCommand>>(v.clone()).ok())
                .unwrap_or_default();
            ParsedSessionUpdate::AvailableCommandsUpdate { commands }
        }
        "usage_update" => {
            let used = update.get("used").and_then(Value::as_u64).unwrap_or(0);
            let size = update.get("size").and_then(Value::as_u64).unwrap_or(0);
            let cost_obj = update.get("cost").and_then(Value::as_object);
            let cost_amount = cost_obj
                .and_then(|c| c.get("amount"))
                .and_then(Value::as_f64);
            let cost_currency = cost_obj
                .and_then(|c| c.get("currency"))
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let meta = update.get("_meta");
            let turn_usage = meta
                .and_then(|m| {
                    m.get("turnUsage")
                        .or_else(|| m.get("antigravity").and_then(|a| a.get("turnUsage")))
                })
                .and_then(|v| serde_json::from_value::<TokenUsage>(v.clone()).ok());
            let effective_limit = update
                .get("effectiveLimit")
                .or_else(|| update.get("autoCompactLimit"))
                .or_else(|| {
                    meta.and_then(|m| {
                        m.get("effectiveLimit")
                            .or_else(|| m.get("autoCompactLimit"))
                            .or_else(|| m.get("auto_compact_limit"))
                            .or_else(|| {
                                m.get("antigravity").and_then(|a| {
                                    a.get("autoCompactLimit")
                                        .or_else(|| a.get("effectiveLimit"))
                                })
                            })
                    })
                })
                .and_then(Value::as_u64)
                .filter(|v| *v > 0);
            ParsedSessionUpdate::UsageUpdate {
                used,
                size,
                turn_usage,
                cost_amount,
                cost_currency,
                effective_limit,
            }
        }
        "compaction_update" | "context_compaction" | "compaction" => {
            let compaction_id = update
                .get("compactionId")
                .or_else(|| update.get("compaction_id"))
                .or_else(|| update.get("id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let status = CompactionStatus::from_wire(
                update
                    .get("status")
                    .or_else(|| update.get("state"))
                    .and_then(Value::as_str),
            );
            let trigger = CompactionTrigger::from_wire(
                update
                    .get("trigger")
                    .or_else(|| update.get("reason"))
                    .and_then(Value::as_str),
            );
            let summary = update
                .get("summary")
                .or_else(|| update.get("retainedSummary"))
                .or_else(|| update.get("text"))
                .and_then(|v| extract_compaction_summary_value(v, true));
            let tokens_before = update
                .get("tokensBefore")
                .or_else(|| update.get("tokens_before"))
                .or_else(|| update.get("beforeTokens"))
                .and_then(Value::as_u64);
            let tokens_after = update
                .get("tokensAfter")
                .or_else(|| update.get("tokens_after"))
                .or_else(|| update.get("afterTokens"))
                .and_then(Value::as_u64);
            let error = update
                .get("error")
                .or_else(|| update.get("errorMessage"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            ParsedSessionUpdate::CompactionUpdate {
                compaction_id,
                status,
                trigger,
                summary,
                tokens_before,
                tokens_after,
                error,
            }
        }
        "compaction_summary_chunk" => {
            let compaction_id = update
                .get("compactionId")
                .or_else(|| update.get("compaction_id"))
                .or_else(|| update.get("id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let text = update
                .get("content")
                .or_else(|| update.get("text"))
                .or_else(|| update.get("delta"))
                .and_then(|v| extract_compaction_summary_value(v, false))
                .unwrap_or_default();
            ParsedSessionUpdate::CompactionSummaryChunk {
                compaction_id,
                text,
            }
        }
        "session_info_update" => {
            let title = update
                .get("title")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let meta = update.get("_meta");
            let thread_status = meta
                .and_then(|m| m.get("codex"))
                .and_then(|c| c.get("threadStatus"))
                .and_then(|ts| ts.get("type").or(Some(ts)))
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let goal = meta
                .and_then(|m| m.get("jetbrains"))
                .and_then(|j| j.get("air"))
                .and_then(|a| a.get("goal"))
                .map(parse_goal_snapshot);
            ParsedSessionUpdate::SessionInfoUpdate {
                title,
                thread_status,
                goal,
            }
        }
        "agent_thought_chunk" => {
            let text = extract_chunk_text(update);
            let message_id = update
                .get("messageId")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            ParsedSessionUpdate::AgentThoughtChunk {
                text,
                message_id,
                subagent_id: extract_meta_subagent_id(update.get("_meta")),
            }
        }
        "agent_message_chunk" => {
            let text = extract_chunk_text(update);
            let message_id = update
                .get("messageId")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let phase = update
                .get("_meta")
                .and_then(|m| m.get("jetbrains"))
                .and_then(|j| j.get("air"))
                .and_then(|a| a.get("phase"))
                .and_then(Value::as_str)
                .map(ToString::to_string);
            ParsedSessionUpdate::AgentMessageChunk {
                text,
                message_id,
                phase,
                subagent_id: extract_meta_subagent_id(update.get("_meta")),
            }
        }
        "tool_call" => {
            let tool_call_id = update
                .get("toolCallId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let title = update
                .get("title")
                .or_else(|| update.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("Tool call")
                .to_string();
            let kind = update
                .get("kind")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let status = update
                .get("status")
                .and_then(parse_tool_call_status)
                .unwrap_or(ToolCallStatus::Pending);
            let locations = update
                .get("locations")
                .and_then(|v| serde_json::from_value::<Vec<ToolCallLocation>>(v.clone()).ok())
                .unwrap_or_default();
            let content = parse_tool_call_content_vec(update.get("content"));
            let raw_input = update.get("rawInput").cloned();
            let raw_output = update.get("rawOutput").cloned();
            let subagent_id = extract_meta_subagent_id(update.get("_meta"));
            let is_background_meta =
                has_background_tool_meta(update.get("_meta")) || subagent_id.is_some();
            ParsedSessionUpdate::ToolCall {
                tool_call_id,
                title,
                kind,
                status,
                locations,
                content,
                raw_input,
                raw_output,
                is_background_meta,
                subagent_id,
            }
        }
        "tool_call_update" => {
            let tool_call_id = update
                .get("toolCallId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let title = update
                .get("title")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let kind = update
                .get("kind")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let parsed_status = update.get("status").and_then(parse_tool_call_status);
            let locations = update
                .get("locations")
                .and_then(|v| serde_json::from_value::<Vec<ToolCallLocation>>(v.clone()).ok());
            let content = update
                .get("content")
                .map(|v| parse_tool_call_content_vec(Some(v)));
            let raw_input = update.get("rawInput").cloned();
            let raw_output = update.get("rawOutput").cloned();

            let meta = update.get("_meta");
            let delta_meta = meta.and_then(|m| {
                m.get("terminal_output_delta")
                    .or_else(|| m.get("terminal_output"))
            });
            let exit_meta = meta.and_then(|m| m.get("terminal_exit"));

            let terminal_meta_id = delta_meta
                .and_then(|d| d.get("terminal_id").or_else(|| d.get("terminalId")))
                .or_else(|| {
                    exit_meta.and_then(|e| e.get("terminal_id").or_else(|| e.get("terminalId")))
                })
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let terminal_output_delta = delta_meta
                .and_then(|d| d.get("data").or_else(|| d.get("output")))
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let terminal_exit_code = exit_meta
                .and_then(|e| e.get("exit_code").or_else(|| e.get("exitCode")))
                .and_then(Value::as_i64)
                .map(|c| c as i32);
            let status = parsed_status.or_else(|| {
                terminal_exit_code.map(|code| {
                    if code == 0 {
                        ToolCallStatus::Completed
                    } else {
                        ToolCallStatus::Failed
                    }
                })
            });

            let subagent_id = extract_meta_subagent_id(meta);
            let is_background_meta = has_background_tool_meta(meta) || subagent_id.is_some();
            ParsedSessionUpdate::ToolCallUpdate {
                tool_call_id,
                title,
                kind,
                status,
                locations,
                content,
                raw_input,
                raw_output,
                terminal_meta_id,
                terminal_output_delta,
                terminal_exit_code,
                is_background_meta,
                subagent_id,
            }
        }
        "state_update" => {
            let state = update
                .get("state")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let background = update
                .get("background")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|item| {
                            let kind = item
                                .get("type")
                                .or_else(|| item.get("kind"))
                                .and_then(Value::as_str)
                                .unwrap_or("other")
                                .to_string();
                            let tool_call_id = item
                                .get("toolCallId")
                                .or_else(|| item.get("tool_call_id"))
                                .and_then(Value::as_str)
                                .map(ToString::to_string);
                            let id = item
                                .get("id")
                                .or_else(|| item.get("terminalId"))
                                .or_else(|| item.get("sessionId"))
                                .or_else(|| item.get("asyncTaskId"))
                                .or_else(|| item.get("toolCallId"))
                                .or_else(|| item.get("tool_call_id"))
                                .and_then(Value::as_str)
                                .map(ToString::to_string)?;
                            let title = item
                                .get("title")
                                .or_else(|| item.get("label"))
                                .or_else(|| item.get("command"))
                                .and_then(Value::as_str)
                                .map(ToString::to_string);
                            Some(AcpBackgroundWorkItem {
                                kind,
                                id,
                                tool_call_id,
                                title,
                            })
                        })
                        .collect::<Vec<_>>()
                });
            ParsedSessionUpdate::StateUpdate { state, background }
        }
        "plan" => {
            let entries = update
                .get("entries")
                .and_then(|v| serde_json::from_value::<Vec<PlanEntry>>(v.clone()).ok())
                .unwrap_or_default();
            ParsedSessionUpdate::Plan { entries }
        }
        "config_option_update" => {
            let config_options = update
                .get("configOptions")
                .and_then(|v| serde_json::from_value::<Vec<ConfigOption>>(v.clone()).ok())
                .unwrap_or_default();
            ParsedSessionUpdate::ConfigOptionUpdate { config_options }
        }
        "current_mode_update" => {
            let current_mode_id = update
                .get("currentModeId")
                .or_else(|| update.get("modeId"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            ParsedSessionUpdate::CurrentModeUpdate { current_mode_id }
        }
        "goal_updated" | "goal_update" => ParsedSessionUpdate::GoalUpdate {
            goal: parse_goal_snapshot(update),
        },
        "subagent_update" => {
            let session_id = update
                .get("sessionId")
                .or_else(|| update.get("session_id"))
                .or_else(|| update.get("subagentId"))
                .or_else(|| update.get("subagent_id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or_default()
                .to_string();
            let title = update
                .get("title")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let description = update
                .get("description")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let state = update
                .get("state")
                .and_then(|v| {
                    v.as_str().or_else(|| {
                        v.get("state")
                            .or_else(|| v.get("status"))
                            .and_then(Value::as_str)
                    })
                })
                .or_else(|| update.get("status").and_then(Value::as_str))
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let cwd = update
                .get("cwd")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            ParsedSessionUpdate::SubagentUpdate {
                session_id,
                title,
                description,
                state,
                cwd,
            }
        }
        "session_message" => {
            let message_id = update
                .get("messageId")
                .or_else(|| update.get("message_id"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let sender_session_id = update
                .get("senderSessionId")
                .or_else(|| update.get("sender_session_id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let recipient_session_id = update
                .get("recipientSessionId")
                .or_else(|| update.get("recipient_session_id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let parent_tool_call_id = update
                .get("parentToolCallId")
                .or_else(|| update.get("parent_tool_call_id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let text = extract_session_message_text(update);
            ParsedSessionUpdate::SessionMessage {
                message_id,
                sender_session_id,
                recipient_session_id,
                parent_tool_call_id,
                text,
            }
        }
        "session_message_chunk" => {
            let message_id = update
                .get("messageId")
                .or_else(|| update.get("message_id"))
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let text = extract_chunk_text(update);
            ParsedSessionUpdate::SessionMessageChunk { message_id, text }
        }
        "subagent_spawned" => ParsedSessionUpdate::SubagentActivity {
            subagent_id: update
                .get("subagent_id")
                .or_else(|| update.get("subagentId"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            description: update
                .get("description")
                .and_then(Value::as_str)
                .map(ToString::to_string),
            is_active: true,
            status: None,
            tokens_used: None,
        },
        "subagent_finished" => ParsedSessionUpdate::SubagentActivity {
            subagent_id: update
                .get("subagent_id")
                .or_else(|| update.get("subagentId"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            description: update
                .get("description")
                .and_then(Value::as_str)
                .map(ToString::to_string),
            is_active: false,
            status: update
                .get("status")
                .and_then(Value::as_str)
                .map(ToString::to_string),
            tokens_used: update
                .get("tokens_used")
                .or_else(|| update.get("tokensUsed"))
                .and_then(Value::as_u64),
        },
        "turn_completed" => {
            let prompt_id = update
                .get("prompt_id")
                .or_else(|| update.get("promptId"))
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let stop_reason = update
                .get("stop_reason")
                .or_else(|| update.get("stopReason"))
                .and_then(|v| serde_json::from_value::<StopReason>(v.clone()).ok())
                .unwrap_or(StopReason::Unknown);
            let elapsed_ms = update
                .get("elapsed_ms")
                .or_else(|| update.get("elapsedMs"))
                .and_then(Value::as_u64);
            let usage = update
                .get("usage")
                .and_then(|v| serde_json::from_value::<TokenUsage>(v.clone()).ok());
            ParsedSessionUpdate::TurnCompleted {
                prompt_id,
                stop_reason,
                elapsed_ms,
                usage,
            }
        }
        other => ParsedSessionUpdate::Unknown {
            update_type: other.to_string(),
            raw: update.clone(),
        },
    }
}

fn extract_meta_subagent_id(meta: Option<&Value>) -> Option<String> {
    let meta = meta?;
    meta.get("subagentId")
        .or_else(|| meta.get("subagent_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn extract_session_message_text(update: &Value) -> String {
    if let Some(arr) = update.get("content").and_then(Value::as_array) {
        let mut out = String::new();
        for block in arr {
            if let Some(t) = block.get("text").and_then(Value::as_str) {
                if !out.is_empty() {
                    out.push('\n');
                }
                out.push_str(t);
            }
        }
        return out;
    }
    extract_chunk_text(update)
}

fn has_background_tool_meta(meta: Option<&Value>) -> bool {
    let Some(meta) = meta else {
        return false;
    };
    if meta
        .get("background")
        .or_else(|| meta.get("isBackground"))
        .or_else(|| meta.get("is_background"))
        .or_else(|| meta.get("detached"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        return true;
    }
    if meta
        .get("asyncTaskId")
        .or_else(|| meta.get("async_task_id"))
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty())
    {
        return true;
    }
    if let Some(air) = meta.get("jetbrains").and_then(|j| j.get("air")) {
        if air.get("asyncTasks").is_some()
            || air.get("background").and_then(Value::as_bool) == Some(true)
        {
            return true;
        }
    }
    false
}

fn extract_chunk_text(update: &Value) -> String {
    if let Some(content) = update.get("content") {
        if let Some(text) = content.get("text").and_then(Value::as_str) {
            return text.to_string();
        }
        if let Some(s) = content.as_str() {
            return s.to_string();
        }
    }
    update
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn parse_tool_call_content_vec(val: Option<&Value>) -> Vec<ToolCallContent> {
    let Some(arr) = val.and_then(Value::as_array) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|item| serde_json::from_value::<ToolCallContent>(item.clone()).ok())
        .collect()
}

pub use crate::providers::grok::{
    encode_grok_ask_user_response, normalize_grok_ask_user_question, GrokAskUserQuestionParams,
    GrokAskUserQuestionResult,
};

/// Single selectable choice inside a [`ConfigOption`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigOptionChoice {
    pub value: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
}

/// Session configuration option returned by `session/new` or `config_option_update`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigOption {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(rename = "type", default = "default_config_type")]
    pub option_type: String,
    #[serde(default)]
    pub current_value: String,
    #[serde(default, deserialize_with = "deserialize_config_option_choices")]
    pub options: Vec<ConfigOptionChoice>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum WireConfigOptionEntry {
    Group {
        #[serde(default)]
        name: Option<String>,
        #[serde(default)]
        group: Option<String>,
        options: Vec<ConfigOptionChoice>,
    },
    Choice(ConfigOptionChoice),
}

fn deserialize_config_option_choices<'de, D>(
    deserializer: D,
) -> Result<Vec<ConfigOptionChoice>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let Some(entries) = Option::<Vec<WireConfigOptionEntry>>::deserialize(deserializer)? else {
        return Ok(Vec::new());
    };
    let mut flattened = Vec::with_capacity(entries.len());
    for entry in entries {
        match entry {
            WireConfigOptionEntry::Group {
                name,
                group,
                options,
            } => {
                let group_label = name
                    .filter(|s| !s.trim().is_empty())
                    .or_else(|| group.filter(|s| !s.trim().is_empty()));
                for mut choice in options {
                    if choice.group.is_none() {
                        choice.group = group_label.clone();
                    }
                    flattened.push(choice);
                }
            }
            WireConfigOptionEntry::Choice(choice) => flattened.push(choice),
        }
    }
    Ok(flattened)
}

fn default_config_type() -> String {
    "select".to_string()
}

/// Slash command advertised via `available_commands_update`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AvailableCommand {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_hint: Option<String>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
}

/// Entry in an agent's execution plan (`plan` update).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanEntry {
    pub content: String,
    #[serde(default = "default_plan_status")]
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<String>,
}

fn default_plan_status() -> String {
    "pending".to_string()
}

/// File location referenced by a tool call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCallLocation {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
}

/// Lifecycle status of an ACP tool call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolCallStatus {
    #[default]
    Pending,
    InProgress,
    Completed,
    Failed,
}

/// Parses canonical ACP `ToolCallStatus` values plus common provider aliases
/// (`running`, `done`, `success`, `error`, `cancelled`, etc.) so non-standard
/// updates never leave tool calls stuck in `in_progress`.
pub fn parse_tool_call_status(val: &Value) -> Option<ToolCallStatus> {
    if let Ok(parsed) = serde_json::from_value::<ToolCallStatus>(val.clone()) {
        return Some(parsed);
    }
    let raw = val.as_str()?.trim().to_ascii_lowercase();
    match raw.as_str() {
        "pending" | "queued" | "waiting" => Some(ToolCallStatus::Pending),
        "in_progress" | "inprogress" | "running" | "active" | "executing" | "started" => {
            Some(ToolCallStatus::InProgress)
        }
        "completed" | "complete" | "done" | "success" | "succeeded" | "ok" | "finished" => {
            Some(ToolCallStatus::Completed)
        }
        "failed" | "fail" | "error" | "errored" | "cancelled" | "canceled" | "aborted"
        | "denied" | "rejected" => Some(ToolCallStatus::Failed),
        _ => None,
    }
}

/// Content block used in prompts and streamed chunks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum ContentBlock {
    Text {
        text: String,
    },
    Image {
        data: String,
        mime_type: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        uri: Option<String>,
    },
    ResourceLink {
        uri: String,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mime_type: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        size: Option<u64>,
    },
    Resource {
        resource: EmbeddedResource,
    },
}

/// Inline resource payload inside [`ContentBlock::Resource`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmbeddedResource {
    pub uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blob: Option<String>,
}

/// Typed content item attached to a tool call.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum ToolCallContent {
    Content {
        content: ContentBlock,
    },
    Diff {
        path: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        old_text: Option<String>,
        new_text: String,
    },
    Terminal {
        terminal_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        command: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
    },
    /// Standard ACP reference linking a tool call to a child subagent session (`PLG-24`).
    Session {
        #[serde(alias = "session_id")]
        session_id: String,
    },
}

/// Reason a `session/prompt` turn terminated.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopReason {
    EndTurn,
    MaxTokens,
    MaxTurnRequests,
    Refusal,
    Cancelled,
    #[default]
    #[serde(other)]
    Unknown,
}

/// Normalized token usage summary supporting camelCase and snake_case ACP fields.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenUsage {
    #[serde(
        alias = "input_tokens",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub input_tokens: Option<u64>,
    #[serde(
        alias = "output_tokens",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub output_tokens: Option<u64>,
    #[serde(
        alias = "cached_read_tokens",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub cached_read_tokens: Option<u64>,
    #[serde(
        alias = "cached_write_tokens",
        alias = "cacheCreationTokens",
        alias = "cache_creation_tokens",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub cached_write_tokens: Option<u64>,
    #[serde(
        alias = "thought_tokens",
        alias = "reasoningTokens",
        alias = "reasoning_tokens",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub thought_tokens: Option<u64>,
    #[serde(
        alias = "total_tokens",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub total_tokens: Option<u64>,
}

/// Lifecycle status of a session-level autonomous `/goal` run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GoalStatus {
    #[default]
    Idle,
    Active,
    Paused,
    Blocked,
    Complete,
    Limited,
}

impl GoalStatus {
    /// Normalizes provider-specific goal status strings (`infra_paused`, `budget_limited`, etc.).
    pub fn from_wire(raw: &str) -> Self {
        let norm = raw.trim().to_lowercase();
        if norm.is_empty() {
            return Self::Idle;
        }
        if norm.contains("paused") {
            return Self::Paused;
        }
        if norm.contains("limit")
            || norm.contains("cancel")
            || norm == "interrupted"
            || norm == "budget_exceeded"
        {
            return Self::Limited;
        }
        match norm.as_str() {
            "active" | "running" | "in_progress" => Self::Active,
            "blocked" | "needs_input" => Self::Blocked,
            "complete" | "completed" | "done" | "goal_completed" => Self::Complete,
            _ => Self::Idle,
        }
    }
}

/// Immutable snapshot of an active or completed autonomous goal on a session.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GoalSnapshot {
    pub status: GoalStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub objective: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_budget: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_used: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_budget_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_used_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_subagent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_rounds: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify_rounds: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_event: Option<String>,
}

/// Parameters for `_session/goal` and legacy `_codex/session/goal_control`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GoalControlParams {
    pub session_id: String,
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub objective: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_budget: Option<u64>,
}

/// Parameters for native mid-turn steering (`session/steer` or custom `steerMethod`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SteerPromptParams {
    pub session_id: String,
    pub prompt: Vec<ContentBlock>,
}

/// Option offered in `session/request_permission`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionOption {
    pub option_id: String,
    pub name: String,
    pub kind: String,
}

/// Incoming `session/request_permission` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionRequest {
    pub session_id: String,
    #[serde(default)]
    pub tool_call: Value,
    #[serde(default)]
    pub options: Vec<PermissionOption>,
}

/// Incoming `elicitation/create` request payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ElicitationRequest {
    #[serde(default = "default_elicitation_mode")]
    pub mode: String,
    #[serde(default)]
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elicitation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_schema: Option<Value>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
}

fn default_elicitation_mode() -> String {
    "form".to_string()
}

/// Response returned for `elicitation/create`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ElicitationResponse {
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<BTreeMap<String, Value>>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
}

/// Envelope for `session/update`, `_x.ai/session/update`, and `_x.ai/session_notification`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionUpdateNotification {
    #[serde(rename = "sessionId", alias = "session_id")]
    pub session_id: String,
    pub update: Value,
}

impl SessionUpdateNotification {
    /// Returns the `sessionUpdate` discriminator string, if present.
    pub fn update_kind(&self) -> Option<&str> {
        self.update.get("sessionUpdate").and_then(Value::as_str)
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    fn fixtures_dir() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("spec")
            .join("fixtures")
    }

    #[test]
    fn parses_golden_agy_session_ndjson_fixture() {
        let path = fixtures_dir().join("agy_session.ndjson");
        let raw = std::fs::read_to_string(&path).expect("agy_session.ndjson should exist");
        let frames: Vec<JsonRpcFrame> = raw
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).expect("valid JSON-RPC frame"))
            .collect();

        assert_eq!(frames.len(), 16);
        assert!(frames[0].is_response());

        let init_val = frames[0].result.clone().expect("init result");
        let init: InitializeResult = serde_json::from_value(init_val).expect("init");
        assert_eq!(init.protocol_version, 1);
        assert_eq!(init.resolved_version(), Some("1.5.25"));
        assert_eq!(init.auth_methods.len(), 2);

        let notifications: Vec<SessionUpdateNotification> = frames[2..=13]
            .iter()
            .map(|f| {
                assert!(f.is_notification());
                let params = f.params.clone().expect("params");
                serde_json::from_value(params).expect("notification")
            })
            .collect();
        assert_eq!(notifications.len(), 12);
        assert_eq!(
            notifications[0].update_kind(),
            Some("available_commands_update")
        );
        assert_eq!(notifications[11].update_kind(), Some("future_agent_update"));
    }

    #[test]
    fn parses_extensions_stream_ndjson_fixture() {
        let path = fixtures_dir().join("extensions_stream.ndjson");
        let raw = std::fs::read_to_string(&path).expect("extensions_stream.ndjson should exist");
        let frames: Vec<JsonRpcFrame> = raw
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).expect("valid JSON-RPC frame"))
            .collect();

        assert_eq!(frames.len(), 10);
        assert_eq!(frames[0].method.as_deref(), Some("_x.ai/session/update"));
        assert_eq!(
            frames[5].method.as_deref(),
            Some("_x.ai/session_notification")
        );
        assert!(frames[9].is_request());
        assert_eq!(frames[9].method.as_deref(), Some("_x.ai/ask_user_question"));

        let ask_val = frames[9].params.clone().expect("ask params");
        let ask: GrokAskUserQuestionParams = serde_json::from_value(ask_val).expect("ask");
        assert_eq!(ask.questions.len(), 2);
        assert_eq!(GoalStatus::from_wire("infra_paused"), GoalStatus::Paused);
        assert_eq!(GoalStatus::from_wire("budget_limited"), GoalStatus::Limited);
    }

    #[test]
    fn parses_grouped_and_flat_config_options_in_session_new() {
        let payload = serde_json::json!({
            "sessionId": "sess-grouped-001",
            "configOptions": [
                {
                    "id": "model",
                    "name": "Model",
                    "category": "model",
                    "type": "select",
                    "currentValue": "[\"provider-a\",\"model-pro\"]",
                    "options": [
                        {
                            "group": "provider-a",
                            "name": "Provider A",
                            "options": [
                                {
                                    "value": "[\"provider-a\",\"model-flash\"]",
                                    "name": "Model Flash"
                                },
                                {
                                    "value": "[\"provider-a\",\"model-pro\"]",
                                    "name": "Model Pro",
                                    "description": "Higher reasoning quality"
                                }
                            ]
                        }
                    ]
                },
                {
                    "id": "reasoning_effort",
                    "name": "Reasoning effort",
                    "category": "thought_level",
                    "type": "select",
                    "currentValue": "high",
                    "options": [
                        { "value": "off", "name": "Off" },
                        { "value": "high", "name": "High" }
                    ]
                },
                {
                    "id": "empty_null",
                    "name": "Empty",
                    "options": null
                }
            ]
        });

        let parsed: SessionNewResult =
            serde_json::from_value(payload).expect("grouped configOptions should deserialize");
        assert_eq!(parsed.config_options.len(), 3);

        let model = &parsed.config_options[0];
        assert_eq!(model.id, "model");
        assert_eq!(model.options.len(), 2);
        assert_eq!(model.options[0].value, "[\"provider-a\",\"model-flash\"]");
        assert_eq!(model.options[0].group.as_deref(), Some("Provider A"));
        assert_eq!(model.options[1].name, "Model Pro");
        assert_eq!(
            model.options[1].description.as_deref(),
            Some("Higher reasoning quality")
        );
        assert_eq!(model.options[1].group.as_deref(), Some("Provider A"));

        let reasoning = &parsed.config_options[1];
        assert_eq!(reasoning.options.len(), 2);
        assert_eq!(reasoning.options[0].group, None);
        assert_eq!(reasoning.options[1].value, "high");

        assert!(parsed.config_options[2].options.is_empty());
    }

    #[test]
    fn parses_grouped_config_option_update_with_group_id_fallback() {
        let update = serde_json::json!({
            "sessionUpdate": "config_option_update",
            "configOptions": [
                {
                    "id": "model",
                    "name": "Model",
                    "category": "model",
                    "type": "select",
                    "currentValue": "m1",
                    "options": [
                        {
                            "group": "provider-a",
                            "options": [
                                { "value": "m1", "name": "Model 1" },
                                { "value": "m2", "name": "Model 2", "group": "Custom Group" }
                            ]
                        },
                        { "value": "m3", "name": "Flat Model" }
                    ]
                }
            ]
        });

        let parsed = parse_session_update(&update);
        match parsed {
            ParsedSessionUpdate::ConfigOptionUpdate { config_options } => {
                assert_eq!(config_options.len(), 1);
                let choices = &config_options[0].options;
                assert_eq!(choices.len(), 3);
                assert_eq!(choices[0].group.as_deref(), Some("provider-a"));
                assert_eq!(choices[1].group.as_deref(), Some("Custom Group"));
                assert_eq!(choices[2].group, None);
            }
            other => panic!("expected ConfigOptionUpdate, got {other:?}"),
        }
    }
}
