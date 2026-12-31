//! First-party `polyglot_app` MCP tool-name extraction and `SessionPortalMeta` projection
//! (`ADR 0007 §3.1, §4.2`).

use serde_json::{Map, Value};

use crate::acp::ToolCallStatus;
use crate::hub::{
    SessionPortalAction, SessionPortalBranchRef, SessionPortalMeta, SessionPortalOutcome,
};

/// Extracts canonical tool name from Polyglot's first-party MCP contract (`call_mcp_tool`
/// wrapper `ToolName`, MCP `tools/call` `name`, or exact canonical `polyglot_*` tool title).
pub(super) fn extract_canonical_tool_name(
    raw_input: Option<&Value>,
    title: &str,
) -> Option<String> {
    if let Some(obj) = raw_input.and_then(Value::as_object) {
        if let Some(name) = obj
            .get("ToolName")
            .or_else(|| obj.get("name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(name.to_string());
        }
    }
    let trimmed = title.trim();
    if trimmed.starts_with("polyglot_") && !trimmed.contains(char::is_whitespace) {
        return Some(trimmed.to_string());
    }
    None
}

/// Projects strongly-typed [`SessionPortalMeta`] from Polyglot's first-party `polyglot_app`
/// MCP contract (`ADR 0007 §3.1, §4.2`).
pub(super) fn project_session_portal(
    tool_name: Option<&str>,
    status: ToolCallStatus,
    raw_input: Option<&Value>,
    raw_output: Option<&Value>,
) -> Option<SessionPortalMeta> {
    let name = tool_name?;
    let action = match name {
        "polyglot_create_session" => SessionPortalAction::CreateSession,
        "polyglot_send_to_session" => SessionPortalAction::SendToSession,
        "polyglot_read_session" => SessionPortalAction::ReadSession,
        "polyglot_read_session_diffs" => SessionPortalAction::ReadSessionDiffs,
        "polyglot_branch_fanout" => SessionPortalAction::BranchFanout,
        "polyglot_branch_peek" => SessionPortalAction::BranchPeek,
        "polyglot_branch_return" => SessionPortalAction::BranchReturn,
        _ => return None,
    };

    // Unwrap `call_mcp_tool` `{ Arguments: { ... } }` if present.
    let args = raw_input.and_then(Value::as_object).and_then(|obj| {
        obj.get("Arguments")
            .and_then(Value::as_object)
            .or(Some(obj))
    });
    let out_obj = raw_output.and_then(Value::as_object);

    let outcome = match status {
        ToolCallStatus::Pending | ToolCallStatus::InProgress => SessionPortalOutcome::Pending,
        ToolCallStatus::Failed => SessionPortalOutcome::Failed,
        ToolCallStatus::Completed => {
            let status_str = out_obj
                .and_then(|o| {
                    o.get("outcome")
                        .or_else(|| o.get("status"))
                        .and_then(Value::as_str)
                })
                .map(|s| s.trim().to_ascii_lowercase());
            match status_str.as_deref() {
                Some("dispatched") => SessionPortalOutcome::Dispatched,
                Some("queued") => SessionPortalOutcome::Queued,
                Some("denied") => SessionPortalOutcome::Denied,
                Some("failed" | "error") => SessionPortalOutcome::Failed,
                _ => SessionPortalOutcome::Ok,
            }
        }
    };

    let str_field = |obj: Option<&Map<String, Value>>, key: &str| -> Option<String> {
        obj?.get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
    };

    let target_session_id =
        str_field(out_obj, "sessionId").or_else(|| str_field(args, "sessionId"));
    let target_node_id = str_field(out_obj, "nodeId").or_else(|| str_field(args, "nodeId"));
    let target_node_name = str_field(out_obj, "nodeName").or_else(|| str_field(args, "nodeName"));
    let target_title = str_field(out_obj, "title").or_else(|| str_field(args, "title"));
    let branch_id = str_field(out_obj, "branchId")
        .or_else(|| str_field(args, "branchId"))
        .or_else(|| str_field(args, "readBranchId"));

    let mut branches = Vec::new();
    if let Some(arr) = out_obj
        .and_then(|o| o.get("branches"))
        .and_then(Value::as_array)
    {
        for b in arr {
            if let Some(bo) = b.as_object() {
                if let Some(bid) = bo
                    .get("branchId")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    branches.push(SessionPortalBranchRef {
                        branch_id: bid.to_string(),
                        agent_profile_id: bo
                            .get("agentProfileId")
                            .and_then(Value::as_str)
                            .map(str::to_string),
                        title: bo.get("title").and_then(Value::as_str).map(str::to_string),
                    });
                }
            }
        }
    }

    let diff_count = out_obj
        .and_then(|o| o.get("diffCount").and_then(Value::as_u64))
        .and_then(|n| u32::try_from(n).ok());

    Some(SessionPortalMeta {
        action,
        outcome,
        target_session_id,
        target_node_id,
        target_node_name,
        target_title,
        branch_id,
        branches,
        diff_count,
    })
}
