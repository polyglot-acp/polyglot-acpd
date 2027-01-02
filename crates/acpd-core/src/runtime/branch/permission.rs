//! Host-policy-driven side-branch MCP server sanitization, URL scoping, branch context directives,
//! and execution permission guard (`ADR 0003 §2`, `ADR 0007 §2`).
//!
//! - **Upstream callers:** `crate::runtime::branch::dispatch`, `crate::runtime::tests::branch`.
//! - **Downstream callees:** `crate::config::HostPolicy`, `crate::providers::extract_raw_input_tool_names`.

use serde_json::{json, Value};

use crate::acp::PermissionRequest;
use crate::config::HostPolicy;

/// Sanitizes MCP servers for a side branch according to explicit per-server descriptor flags
/// (`stripInBranch`, `allowInReadonlyBranch`) and the injected [`HostPolicy`], stripping
/// host-prohibited servers and rewriting host-scoped routes to append `/branches/<branchId>`
/// (`ADR 0003 §2`, `ADR 0007 P0-02 & P0-07`).
///
/// Control metadata fields (`stripInBranch`, `allowInReadonlyBranch`) are stripped from the
/// returned server objects before forwarding to upstream ACP agents.
pub(crate) fn prepare_side_branch_mcp_servers(
    raw_servers: Vec<Value>,
    branch_id: &str,
    read_only: bool,
    allow_http_mcp: bool,
    policy: &HostPolicy,
) -> Vec<Value> {
    let mut out = Vec::with_capacity(raw_servers.len());
    for mut srv in raw_servers {
        let (strip_in_branch, allow_in_readonly_branch) = match srv.as_object_mut() {
            Some(obj) => (
                obj.remove("stripInBranch").and_then(|v| v.as_bool()),
                obj.remove("allowInReadonlyBranch")
                    .and_then(|v| v.as_bool()),
            ),
            None => (None, None),
        };
        let name_lower = srv
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let kind_lower = srv
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let url_str = srv
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let url_lower = url_str.to_ascii_lowercase();

        let should_strip_all = match strip_in_branch {
            Some(explicit) => explicit,
            None => policy.should_strip_branch_mcp(&name_lower, &url_lower),
        };
        if should_strip_all {
            continue;
        }
        if read_only {
            let should_strip_ro = match allow_in_readonly_branch {
                Some(allowed) => !allowed,
                None => policy.should_strip_readonly_branch_mcp(&name_lower),
            };
            if should_strip_ro {
                continue;
            }
        }
        if matches!(kind_lower.as_str(), "http" | "sse") && !allow_http_mcp {
            continue;
        }

        if policy.should_scope_mcp_to_branch(&name_lower, &url_lower) && !url_str.is_empty() {
            let rewritten = append_branch_scope_to_url(&url_str, branch_id);
            if let Some(obj) = srv.as_object_mut() {
                obj.insert("url".to_string(), Value::String(rewritten));
            }
        }
        out.push(srv);
    }
    out
}

/// Appends `/branches/<branch_id>` to the path component of an HTTP(S) URL (before any `?` or `#`).
pub(crate) fn append_branch_scope_to_url(url: &str, branch_id: &str) -> String {
    let split_idx = url.find(['?', '#']).unwrap_or(url.len());
    let (base, suffix) = url.split_at(split_idx);
    let trimmed_base = base.trim_end_matches('/');
    if trimmed_base.contains("/branches/") {
        return url.to_string();
    }
    format!("{trimmed_base}/branches/{branch_id}{suffix}")
}

fn normalize_mcp_tool_name(raw: &str) -> String {
    let trimmed = raw.trim().to_ascii_lowercase();
    let tail = trimmed
        .rsplit("__")
        .next()
        .unwrap_or(&trimmed)
        .rsplit([':', '/', '.'])
        .next()
        .unwrap_or(&trimmed);
    tail.trim().to_string()
}

fn extract_permission_tool_names(tool_call: &Value, policy: &HostPolicy) -> Vec<String> {
    let mut names = Vec::new();
    for key in ["toolName", "name", "title"] {
        if let Some(s) = tool_call.get(key).and_then(Value::as_str) {
            let normalized = normalize_mcp_tool_name(s);
            if !normalized.is_empty() {
                names.push(normalized);
            }
            // Also check whitespace tokens in title (e.g. "Call polyglot_branch_return")
            for tok in s.split(|c: char| c.is_whitespace() || matches!(c, '(' | ')' | '`')) {
                let norm_tok = normalize_mcp_tool_name(tok);
                if policy.is_known_policy_tool(&norm_tok) {
                    names.push(norm_tok);
                }
            }
        }
    }
    if let Some(raw_in) = tool_call.get("rawInput") {
        for raw_name in crate::providers::extract_raw_input_tool_names(raw_in) {
            let normalized = normalize_mcp_tool_name(&raw_name);
            if !normalized.is_empty() {
                names.push(normalized);
            }
        }
    }
    names
}

/// Builds a non-destructive per-tool denial outcome (`reject_once` preferred)
/// so the agent can recover and finish its turn instead of aborting the entire
/// prompt turn via ACP `outcome: "cancelled"`. Falls back to `cancelled` only
/// when the agent provided no reject option.
fn deny_side_branch_permission(req: &PermissionRequest) -> Value {
    let reject = req
        .options
        .iter()
        .find(|o| o.kind == "reject_once")
        .or_else(|| req.options.iter().find(|o| o.kind == "reject_always"))
        .or_else(|| {
            req.options
                .iter()
                .find(|o| o.kind.to_ascii_lowercase().contains("reject"))
        });
    match reject {
        Some(opt) => json!({
            "outcome": {
                "outcome": "selected",
                "optionId": opt.option_id,
            }
        }),
        None => json!({ "outcome": { "outcome": "cancelled" } }),
    }
}

/// Enforces side-branch execution permissions using the injected [`HostPolicy`]:
/// - Always blocks tools in [`HostPolicy::always_forbidden_branch_tools`].
/// - In read-only mode (`bypass_permissions == false`), explicitly denies
///   [`HostPolicy::readonly_forbidden_mcp_tools`], allows
///   [`HostPolicy::readonly_allowed_mcp_tools`] and read-only ACP tool kinds (`read`, `search`,
///   `fetch`, `think`), and rejects everything else via `reject_once` (falling back to `cancelled`
///   only if no reject option exists).
/// - In bypass mode (`bypass_permissions == true`, so `read_only == false`), auto-approves using
///   the preferred allow option (except tools in `always_forbidden_branch_tools`).
pub(crate) fn decide_side_branch_permission(
    params: Option<Value>,
    read_only: bool,
    policy: &HostPolicy,
) -> Value {
    let parsed = params.and_then(|v| serde_json::from_value::<PermissionRequest>(v).ok());
    let Some(req) = parsed else {
        return json!({ "outcome": { "outcome": "cancelled" } });
    };

    let tool_names = extract_permission_tool_names(&req.tool_call, policy);
    if tool_names
        .iter()
        .any(|n| policy.is_tool_always_forbidden(n))
    {
        return deny_side_branch_permission(&req);
    }

    if read_only {
        if tool_names
            .iter()
            .any(|n| policy.is_tool_forbidden_in_readonly(n))
        {
            return deny_side_branch_permission(&req);
        }

        let is_safe_readonly_mcp = tool_names
            .iter()
            .any(|n| policy.is_tool_allowed_in_readonly(n));

        let kind = req
            .tool_call
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let is_safe_read = matches!(kind.as_str(), "read" | "search" | "fetch" | "think");
        if !is_safe_read && !is_safe_readonly_mcp {
            return deny_side_branch_permission(&req);
        }
    }

    let chosen = req
        .options
        .iter()
        .find(|o| o.kind == "allow_once" || o.kind == "allow_always")
        .or_else(|| req.options.first());
    match chosen {
        Some(opt) => json!({
            "outcome": {
                "outcome": "selected",
                "optionId": opt.option_id,
            }
        }),
        None => json!({ "outcome": { "outcome": "cancelled" } }),
    }
}
