//! External CLI launch, generic ACP transport, declarative manifests, and isolated per-provider
//! dialect adapters (`ADR 0003 §1`).
//!
//! - **Upstream callers:** `crate::engine` (`runtime`), `crate::reducer` (`state`), `acpd-ffi`, `acpd-daemon`.
//! - **Downstream callees:** `crate::hub::AgentProviderKind`, `crate::error::AcpdError`, OS process/stdio primitives.

pub mod acp;
pub mod agy;
pub mod codex;
pub mod deepseek;
pub mod grok;
pub mod manifest;

use serde_json::Value;

use crate::hub::AgentProviderKind;
use crate::providers::acp::wire::InitializeResult;
use crate::providers::manifest::ProviderManifest;

/// Returns `true` when an ACP connection to `manifest` should forward HTTP/SSE MCP servers,
/// accounting for both `initialize` capabilities and per-vendor quirks (`ADR 0003 §1`).
pub fn supports_http_mcp_for_provider(
    init_result: &InitializeResult,
    manifest: &ProviderManifest,
) -> bool {
    if init_result.supports_http_mcp() || manifest.capabilities.force_http_mcp {
        return true;
    }
    match manifest.provider_kind {
        AgentProviderKind::Antigravity => agy::FORCE_HTTP_MCP,
        AgentProviderKind::Codex => codex::FORCE_HTTP_MCP,
        AgentProviderKind::Grok => grok::FORCE_HTTP_MCP,
        AgentProviderKind::Custom => deepseek::FORCE_HTTP_MCP,
    }
}

/// Returns `true` if `method` is a standard or vendor-aliased ACP session-update notification
/// (`session/update`, `_x.ai/session/update`, `_x.ai/session_notification`).
pub fn is_session_update_notification(method: &str) -> bool {
    method == "session/update" || grok::is_session_update_method(method)
}

/// Returns `true` if `method` is an interactive user-question RPC that side branches must suppress
/// (`elicitation/create`, `_x.ai/ask_user_question`).
pub fn is_interactive_question_rpc(method: &str) -> bool {
    method == "elicitation/create" || method == grok::ASK_USER_QUESTION_METHOD
}

/// Extracts candidate tool names from ACP `toolCall.rawInput`, handling both standard camelCase
/// (`toolName`/`name`) and Antigravity's PascalCase (`ToolName`) quirk (`providers::agy`).
pub fn extract_raw_input_tool_names(raw_input: &Value) -> Vec<String> {
    agy::extract_raw_input_tool_names(raw_input)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn provider_notification_and_question_classifiers_isolate_vendor_methods() {
        assert!(is_session_update_notification("session/update"));
        assert!(is_session_update_notification("_x.ai/session/update"));
        assert!(is_session_update_notification("_x.ai/session_notification"));
        assert!(!is_session_update_notification("session/cancel"));

        assert!(is_interactive_question_rpc("elicitation/create"));
        assert!(is_interactive_question_rpc("_x.ai/ask_user_question"));
        assert!(!is_interactive_question_rpc("session/request_permission"));
    }

    #[test]
    fn raw_input_tool_name_extraction_handles_pascal_and_camel_case() {
        let agy_payload = json!({
            "ServerName": "polyglot_app",
            "ToolName": "polyglot_list_sessions",
            "Arguments": {}
        });
        assert_eq!(
            extract_raw_input_tool_names(&agy_payload),
            vec!["polyglot_list_sessions".to_string()]
        );

        let std_payload = json!({ "toolName": "read_file", "name": "fs_read" });
        let extracted = extract_raw_input_tool_names(&std_payload);
        assert!(extracted.contains(&"read_file".to_string()));
        assert!(extracted.contains(&"fs_read".to_string()));
    }
}
