//! Antigravity (`agy acp`) provider quirk adapter (`ADR 0003 §1`, `PLG-25`).
//!
//! - **Upstream callers:** `crate::providers` facade, `crate::engine::connection` notification
//!   normalizer, and `crate::engine::branch` permission guards.
//! - **Downstream callees:** `crate::providers::acp::wire`, `serde_json::Value`, `uuid::Uuid`.

use serde_json::Value;
use uuid::Uuid;

use crate::providers::acp::wire::ParsedSessionUpdate;

/// Antigravity accepts HTTP MCP servers in `session/new` even when `initialize` omits the
/// explicit `mcpCapabilities.http` boolean (`spec/providers/antigravity.yaml`).
pub const FORCE_HTTP_MCP: bool = true;

/// Extracts tool name candidates from ACP `toolCall.rawInput`, handling Antigravity's PascalCase
/// `rawInput.ToolName` quirk alongside standard `toolName` / `name` keys (`ADR 0003`, `polyglot-acpd#10`).
pub fn extract_raw_input_tool_names(raw_input: &Value) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(obj) = raw_input.as_object() {
        for (k, v) in obj {
            if matches!(k.to_ascii_lowercase().as_str(), "toolname" | "name") {
                if let Some(s) = v.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    out.push(s.to_string());
                }
            }
        }
    }
    out
}

/// Extracts the child subagent conversation UUID from Antigravity's flat-stream `toolCallId`
/// encoding (`<uuid>:<call_id>`, empirically verified on `agy acp` v1.6.7, `PLG-25`).
///
/// Parent tool calls emit plain `call_<digits>` IDs without a UUID prefix and return `None`.
pub fn extract_subagent_id_from_tool_call_id(tool_call_id: &str) -> Option<&str> {
    let (prefix, suffix) = tool_call_id.split_once(':')?;
    if suffix.trim().is_empty() {
        return None;
    }
    // Require canonical hyphenated UUIDv* prefix (36 chars) so arbitrary colon-delimited
    // MCP or shell IDs are never misclassified as Antigravity subagents.
    if prefix.len() == 36 && Uuid::parse_str(prefix).is_ok() {
        Some(prefix)
    } else {
        None
    }
}

/// Normalizes an Antigravity flat-stream `ParsedSessionUpdate` (`PLG-25`) into the canonical
/// `acpd-core` subagent attribution representation used by standard ACP Subagent Sessions
/// (`PLG-24`).
///
/// Keeps Antigravity's `<uuid>:call_...` wire quirk strictly inside `providers/agy` so
/// downstream `state/`, `semantic`, and Hub Protocol v1 clients stay completely provider-agnostic.
pub fn normalize_flat_subagent_update(update: &mut ParsedSessionUpdate) {
    match update {
        ParsedSessionUpdate::ToolCall {
            tool_call_id,
            is_background_meta,
            subagent_id,
            ..
        }
        | ParsedSessionUpdate::ToolCallUpdate {
            tool_call_id,
            is_background_meta,
            subagent_id,
            ..
        } if subagent_id.is_none() => {
            if let Some(sub_id) = extract_subagent_id_from_tool_call_id(tool_call_id) {
                *subagent_id = Some(sub_id.to_string());
                *is_background_meta = true;
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::acp::wire::ToolCallStatus;

    #[test]
    fn extracts_uuid_prefix_from_agy_subagent_tool_call_id() {
        assert_eq!(
            extract_subagent_id_from_tool_call_id(
                "2b7b9664-cf50-4ec7-8a3b-0a9db694062c:call_418267431584311642"
            ),
            Some("2b7b9664-cf50-4ec7-8a3b-0a9db694062c")
        );
        assert_eq!(
            extract_subagent_id_from_tool_call_id("call_16900308472057140956"),
            None
        );
        assert_eq!(
            extract_subagent_id_from_tool_call_id("mcp_server:tool_name"),
            None
        );
        assert_eq!(
            extract_subagent_id_from_tool_call_id("2b7b9664-cf50-4ec7-8a3b-0a9db694062c:"),
            None
        );
    }

    #[test]
    fn normalizes_agy_flat_tool_call_into_subagent_attribution() {
        let mut upd = ParsedSessionUpdate::ToolCall {
            tool_call_id: "4fe9b5d1-123e-4d54-b6f2-df6b3d67e931:call_10627175847023531462"
                .to_string(),
            title: "File /workspace/AGENTS.md".to_string(),
            kind: Some("read".to_string()),
            status: ToolCallStatus::InProgress,
            locations: Vec::new(),
            content: Vec::new(),
            raw_input: None,
            raw_output: None,
            is_background_meta: false,
            subagent_id: None,
        };
        normalize_flat_subagent_update(&mut upd);
        match upd {
            ParsedSessionUpdate::ToolCall {
                is_background_meta,
                subagent_id,
                ..
            } => {
                assert!(is_background_meta);
                assert_eq!(
                    subagent_id.as_deref(),
                    Some("4fe9b5d1-123e-4d54-b6f2-df6b3d67e931")
                );
            }
            other => panic!("unexpected variant {other:?}"),
        }
    }
}
