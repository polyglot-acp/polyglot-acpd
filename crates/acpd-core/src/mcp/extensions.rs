//! Opt-in standard host extension tool schema definitions (`ADR 0005`).
//!
//! These tools control host-local UI presentation rather than headless session orchestration, so
//! they are intentionally excluded from the core `polyglot_app` toolset and mounted explicitly by
//! UI hosts (Desktop, Mobile PDA, Web) through [`crate::mcp::HostExtensionBridge`].
//!
//! - **Upstream callers:** Desktop/Mobile hosts, `acpd-ffi` (`acpd_mcp_protocol_spec_json`), and
//!   protocol contract tests.
//! - **Downstream callees:** `crate::mcp::types`.

use std::collections::BTreeMap;

use serde_json::json;

use super::types::{McpToolAnnotations, McpToolDefinition};

/// Canonical tool name for toggling UI chain-of-thought visibility (`ADR 0005`).
pub const TOOL_SET_COT_VISIBILITY: &str = "polyglot_set_cot_visibility";

/// Canonical tool name for switching Mobile/UI global interface mode (`ADR 0005`).
pub const TOOL_SET_UI_MODE: &str = "polyglot_set_ui_mode";

/// Standard host extension schema for `polyglot_set_cot_visibility` (`ADR 0005`).
///
/// Unifies Desktop and Mobile semantics by supporting session-scoped isolation (`sessionId` +
/// `scope: "session"`) alongside `"global"` default changes without mutating stored history.
pub fn cot_visibility_extension_tool() -> McpToolDefinition {
    McpToolDefinition {
        name: TOOL_SET_COT_VISIBILITY.to_string(),
        description: "Show or hide agent chain-of-thought (CoT) reasoning cards in the Polyglot UI locally or on a remote node (stored transcript history is never mutated). Defaults to session-scoped isolation for sessionId or the calling session so concurrent sessions stay independent; pass scope=\"global\" (or omit session context) to change the app-wide default. Omit \"visible\" to query the current state.".to_string(),
        annotations: McpToolAnnotations::idempotent_write(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "visible": {
                    "type": "boolean",
                    "description": "When true, show agent thought cards; when false, hide them for the target session (or global default when scope=\"global\"). Omit to query the current setting."
                },
                "sessionId": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Optional target session ID. Defaults to the calling session when invoked from a session-scoped MCP endpoint."
                },
                "scope": {
                    "type": "string",
                    "enum": ["session", "global"],
                    "description": "Visibility scope: \"session\" (default whenever sessionId or caller session context is present) or \"global\" (app-wide default)."
                },
                "nodeId": {
                    "type": "string",
                    "description": "Optional remote Polyglot node ID (from polyglot_list_nodes). Omit to apply locally; set to forward to a remote host over the Relay Hub."
                }
            }
        }),
    }
}

/// Standard host extension schema for `polyglot_set_ui_mode` (`ADR 0005`).
///
/// Mounted by hosts that expose dual conversational/engineering modes (e.g. Mobile PDA `"room"` vs.
/// `"studio"`).
pub fn ui_mode_extension_tool() -> McpToolDefinition {
    McpToolDefinition {
        name: TOOL_SET_UI_MODE.to_string(),
        description: "Switch the host Polyglot interface mode between \"room\" (calm editorial conversation with CoT hidden by default) and \"studio\" (full engineering cockpit with CoT visible by default). Respects recent manual user toggles unless force=true.".to_string(),
        annotations: McpToolAnnotations::idempotent_write(),
        input_schema: json!({
            "type": "object",
            "required": ["mode"],
            "properties": {
                "mode": {
                    "type": "string",
                    "enum": ["room", "studio"],
                    "description": "Target global interface mode (\"room\" or \"studio\")."
                },
                "showCot": {
                    "type": "boolean",
                    "description": "Optional explicit chain-of-thought visibility override alongside the mode switch. Defaults to true in \"studio\" and false in \"room\" when omitted."
                },
                "force": {
                    "type": "boolean",
                    "description": "When false (default), defers to a recent manual user mode toggle and returns applied=false with reason=\"recent_manual_override\". Pass true only when explicitly instructed by the user."
                },
                "nodeId": {
                    "type": "string",
                    "description": "Optional remote Polyglot node ID (from polyglot_list_nodes). Omit to apply locally; set to forward to a remote host over the Relay Hub."
                }
            }
        }),
    }
}

/// Returns all opt-in first-party host extension tool definitions keyed by tool name (`ADR 0005`).
pub fn standard_extension_tool_catalog() -> BTreeMap<String, McpToolDefinition> {
    let mut map = BTreeMap::new();
    let cot = cot_visibility_extension_tool();
    map.insert(cot.name.clone(), cot);
    let ui_mode = ui_mode_extension_tool();
    map.insert(ui_mode.name.clone(), ui_mode);
    map
}
