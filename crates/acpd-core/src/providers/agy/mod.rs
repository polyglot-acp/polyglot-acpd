//! Antigravity (`agy acp`) provider quirk adapter (`ADR 0003 §1`).
//!
//! - **Upstream callers:** `crate::providers` facade and `crate::engine::branch` permission guards.
//! - **Downstream callees:** `serde_json::Value` only.

use serde_json::Value;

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
