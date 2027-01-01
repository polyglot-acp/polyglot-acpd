//! Canonical `polyglot_app` MCP tool schema registry, `initialize.instructions` builder,
//! permission-inheritance resolver, and host extension collision guard (`ADR 0005`).
//!
//! - **Upstream callers:** `mcp::router`, `acpd-core::runtime::prompt`, `acpd-ffi`, and contract
//!   tests (`tests/mcp_contract.rs`).
//! - **Downstream callees:** `config::McpProtocolConfig`, `mcp::extensions`, `mcp::types`.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Map, Value};

use crate::config::McpProtocolConfig;

use super::extensions::standard_extension_tool_catalog_with_config;
use super::types::{
    validate_tool_arguments, ArgumentValidationError, McpPlanServerSpec, McpProtocolSpec,
    McpToolAnnotations, McpToolDefinition, POLYGLOT_APP_MCP_SERVER_NAME,
    POLYGLOT_PLAN_MCP_SERVER_NAME, TOOL_UPDATE_PLAN,
};

/// Canonical core tool name for querying or updating live session reasoning effort (`PLG-77`).
pub const TOOL_SET_REASONING_EFFORT: &str = "polyglot_set_reasoning_effort";

/// Canonical names of the 19 cross-platform core orchestration tools (`ADR 0005`, `PLG-77`).
pub const CORE_TOOL_NAMES: &[&str] = &[
    "polyglot_list_nodes",
    "polyglot_list_projects",
    "polyglot_add_project",
    "polyglot_update_project",
    "polyglot_remove_project",
    "polyglot_list_worktrees",
    "polyglot_create_worktree",
    "polyglot_list_sessions",
    "polyglot_create_session",
    "polyglot_update_session",
    "polyglot_delete_session",
    "polyglot_read_session",
    "polyglot_search_sessions",
    "polyglot_read_session_diffs",
    "polyglot_send_to_session",
    "polyglot_branch_fanout",
    "polyglot_branch_return",
    "polyglot_branch_peek",
    TOOL_SET_REASONING_EFFORT,
];

/// Canonical system prompt instruction appended when `polyglot_plan` (`update_plan`) is attached
/// (`ADR 0005`, `PLG-77`).
///
/// Origin: Aligned verbatim with Desktop `PolyglotPlanMcpServer.planProtocolInstruction` and
/// Mobile `PdaMcpServer` plan protocol conventions.
pub const PLAN_PROTOCOL_INSTRUCTION: &str = "\
Polyglot Plan Protocol:\n\
1. For any multi-step task (3+ steps) and whenever you are in Plan mode, \
call the MCP tool `polyglot_plan:update_plan` with the full ordered `steps` \
array (`{ \"title\": \"<concise imperative step>\", \"status\": \"pending\" | \
\"in_progress\" | \"completed\" | \"skipped\" | \"failed\" }`) so the user sees live \
progress in Polyglot's Plan panel.\n\
2. Update `polyglot_plan:update_plan` as you move between steps (mark the \
active step `in_progress` and finished steps `completed`).\n\
3. When in Plan mode, ALWAYS call `polyglot_plan:update_plan` with all \
planned steps as `pending` BEFORE presenting your final plan, AND include \
a `## Steps` section in your proposed plan where each step is a single \
numbered line (`1. <concise imperative step>`).";

/// Canonical `<polyglot_branch_protocol>` system prompt template appended to mainline prompts
/// when autonomous side-branch orchestration is enabled (`ADR 0007`, `PLG-77`).
///
/// Placeholders:
/// - `{max_fanout_targets}`: populated from `McpProtocolConfig::branch_max_fanout_targets`.
/// - `{available_agents}`: populated by the host with active agent profile IDs (preserved as a
///   placeholder when rendered without host-specific agent IDs).
/// - `{max_fanout_depth}`: populated from `McpProtocolConfig::branch_max_fanout_depth`.
pub const MAINLINE_BRANCH_SYSTEM_INSTRUCTION_TEMPLATE: &str = "\
<polyglot_branch_protocol>\n\
You can orchestrate isolated side branches on this session using the Polyglot MCP tools:\n\
- `polyglot_branch_fanout`: spawn 1–{max_fanout_targets} parallel read-only side branches (available agent IDs: {available_agents}). Set `returnPolicy` to `\"direct\"` for single-turn direct return onto `main`, or `\"manual\"` to keep side branches open where users can compare/adopt and branch agents can call `polyglot_branch_return` when ready. Nested fan-out depth is capped at `max_fanout_depth = {max_fanout_depth}`.\n\
- `polyglot_branch_peek`: inspect mainline updates since fork and sibling branch summary previews without polluting context.\n\
- `polyglot_branch_return`: land a branch conclusion onto canonical `main` (inside a side branch, `branchId` defaults to your own branch).\n\
</polyglot_branch_protocol>";

/// Session-creation parameters that MUST remain strictly symmetric between
/// `polyglot_create_session` and `polyglot_send_to_session` (implicit creation path) (`ADR 0005`).
pub const SHARED_SESSION_CREATION_PARAMS: &[&str] = &[
    "bypassPermissions",
    "agentId",
    "workspacePath",
    "projectId",
    "nodeId",
    "title",
];

/// Errors raised when assembling an [`McpToolRegistry`] with invalid host extensions (`ADR 0005`).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum McpRegistryError {
    #[error("host extension tool name cannot be empty")]
    EmptyExtensionToolName,
    #[error("host extension tool \"{0}\" collides with a reserved polyglot_app core tool")]
    CoreToolCollision(String),
    #[error("duplicate host extension tool name \"{0}\"")]
    DuplicateExtensionTool(String),
}

/// Error raised when an approval-gated (non-bypass) caller attempts to escalate a newly created
/// session or side branch to `bypassPermissions: true` (`ADR 0005`).
///
/// Origin: Security invariant preventing prompt-injected or restricted agent sessions from
/// unilaterally escaping approval gates via `polyglot_create_session`, `polyglot_send_to_session`,
/// or `polyglot_branch_fanout`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("permission escalation denied: a non-bypass calling session cannot enable bypassPermissions=true")]
pub struct BypassPermissionEscalationError;

/// Resolves the effective `bypassPermissions` setting for session creation while enforcing the
/// no-escalation security ceiling (`ADR 0005`).
///
/// Invariant:
/// - If `caller_session_is_scoped` is `true` and `caller_bypass_permissions != Some(true)`,
///   requesting `explicit_bypass_permissions == Some(true)` returns
///   [`BypassPermissionEscalationError`].
/// - If `caller_bypass_permissions == Some(false)`, requesting `Some(true)` ALWAYS returns
///   [`BypassPermissionEscalationError`].
/// - Trusted non-session callers (`!caller_session_is_scoped` and `caller_bypass_permissions.is_none()`)
///   and already-privileged callers (`caller_bypass_permissions == Some(true)`) may explicitly
///   request `true` or downgrade to `false`.
/// - When `explicit_bypass_permissions` is `None`: inherits `caller_bypass_permissions.unwrap_or(false)`
///   if `inherit_when_omitted` is `true` (`polyglot_send_to_session`), else defaults to `false`
///   (`polyglot_create_session`).
pub fn resolve_session_bypass_permissions(
    explicit_bypass_permissions: Option<bool>,
    caller_bypass_permissions: Option<bool>,
    caller_session_is_scoped: bool,
    inherit_when_omitted: bool,
) -> Result<bool, BypassPermissionEscalationError> {
    if explicit_bypass_permissions == Some(true) {
        let escalation_blocked = caller_bypass_permissions == Some(false)
            || (caller_session_is_scoped && caller_bypass_permissions != Some(true));
        if escalation_blocked {
            return Err(BypassPermissionEscalationError);
        }
        return Ok(true);
    }

    if let Some(explicit) = explicit_bypass_permissions {
        return Ok(explicit);
    }

    if inherit_when_omitted {
        Ok(caller_bypass_permissions.unwrap_or(false))
    } else {
        Ok(false)
    }
}

/// Resolves the effective `bypassPermissions` setting when `polyglot_send_to_session` implicitly
/// creates a new target session (`sessionId` omitted) (`ADR 0005`).
///
/// Invariant:
/// - Rejects privilege escalation (`explicit == Some(true)` when `caller_bypass_permissions == Some(false)`).
/// - Explicit `Some(false)` always downgrades to `false`.
/// - Omitted `None` inherits `caller_bypass_permissions`, falling back safely to `false`.
pub fn resolve_implicit_bypass_permissions(
    explicit_bypass_permissions: Option<bool>,
    caller_bypass_permissions: Option<bool>,
) -> Result<bool, BypassPermissionEscalationError> {
    resolve_session_bypass_permissions(
        explicit_bypass_permissions,
        caller_bypass_permissions,
        false,
        true,
    )
}

/// Maps a raw tool name (including backwards-compatible `*_folder*` aliases) to its canonical core
/// tool name, returning `None` if the name is not a built-in core orchestration tool (`ADR 0005`).
pub fn resolve_canonical_core_tool_name(raw_name: &str) -> Option<&'static str> {
    match raw_name.trim() {
        "polyglot_list_nodes" => Some("polyglot_list_nodes"),
        "polyglot_list_projects" | "polyglot_list_folders" => Some("polyglot_list_projects"),
        "polyglot_add_project" | "polyglot_add_folder" => Some("polyglot_add_project"),
        "polyglot_update_project" | "polyglot_update_folder" => Some("polyglot_update_project"),
        "polyglot_remove_project" | "polyglot_remove_folder" => Some("polyglot_remove_project"),
        "polyglot_list_worktrees" => Some("polyglot_list_worktrees"),
        "polyglot_create_worktree" => Some("polyglot_create_worktree"),
        "polyglot_list_sessions" => Some("polyglot_list_sessions"),
        "polyglot_create_session" => Some("polyglot_create_session"),
        "polyglot_update_session" => Some("polyglot_update_session"),
        "polyglot_delete_session" => Some("polyglot_delete_session"),
        "polyglot_read_session" => Some("polyglot_read_session"),
        "polyglot_search_sessions" => Some("polyglot_search_sessions"),
        "polyglot_read_session_diffs" => Some("polyglot_read_session_diffs"),
        "polyglot_send_to_session" => Some("polyglot_send_to_session"),
        "polyglot_branch_fanout" => Some("polyglot_branch_fanout"),
        "polyglot_branch_return" => Some("polyglot_branch_return"),
        "polyglot_branch_peek" => Some("polyglot_branch_peek"),
        "polyglot_set_reasoning_effort" => Some(TOOL_SET_REASONING_EFFORT),
        _ => None,
    }
}

/// Returns `true` when `raw_value` represents a disabling or zero-reasoning effort value rejected
/// by the `polyglot_set_reasoning_effort` safe lower bound (`PLG-77`).
///
/// Origin: Cross-platform safety invariant preventing agents from silently turning off reasoning
/// via `"none"`, `"off"`, `"disabled"`, `"0"`, `"0k"`, `"0 tokens"`, or `*_off`/`no_think*` tokens.
pub fn is_disabling_reasoning_effort(raw_value: &str) -> bool {
    let normalized = normalize_effort_token(raw_value);
    if normalized.is_empty() {
        return false;
    }
    if is_zero_budget_token(&normalized) {
        return true;
    }
    if matches!(
        normalized.as_str(),
        "none"
            | "off"
            | "disabled"
            | "disable"
            | "zero"
            | "false"
            | "no"
            | "nothink"
            | "no_think"
            | "nothinking"
            | "no_thinking"
            | "thinking_off"
            | "reasoning_off"
    ) {
        return true;
    }
    if normalized.starts_with("no_think")
        || normalized.starts_with("disable_")
        || normalized.starts_with("zero_")
    {
        return true;
    }
    normalized.rsplit('_').next().is_some_and(|suffix| {
        matches!(suffix, "off" | "none" | "disabled") || is_zero_budget_token(suffix)
    })
}

fn normalize_effort_token(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut last_was_sep = false;
    for ch in raw.trim().chars() {
        if ch.is_whitespace() || ch == '-' || ch == '_' {
            if !out.is_empty() && !last_was_sep {
                out.push('_');
                last_was_sep = true;
            }
        } else {
            out.extend(ch.to_lowercase());
            last_was_sep = false;
        }
    }
    if out.ends_with('_') {
        out.pop();
    }
    out
}

fn is_zero_budget_token(normalized: &str) -> bool {
    let stripped = normalized
        .strip_suffix("_tokens")
        .or_else(|| normalized.strip_suffix("_token"))
        .or_else(|| normalized.strip_suffix("tokens"))
        .or_else(|| normalized.strip_suffix("token"))
        .or_else(|| normalized.strip_suffix("_k"))
        .or_else(|| normalized.strip_suffix('k'))
        .unwrap_or(normalized);
    if stripped.is_empty() {
        return false;
    }
    let has_digit = stripped.bytes().any(|b| b.is_ascii_digit());
    has_digit && stripped.parse::<f64>().is_ok_and(|n| n == 0.0)
}

/// Builds the authoritative MCP `initialize.instructions` document for `polyglot_app` (`ADR 0005`).
///
/// Enforces:
/// 1. Async-First cross-session dispatch (`waitForTurn: false` mandatory for long-running work;
///    `waitForTurn: true` restricted strictly to `<sync_probe_recommended_max_sec>s` probes).
/// 2. Permission symmetry and caller inheritance semantics between `polyglot_create_session` and
///    `polyglot_send_to_session`.
/// 3. Concrete, copy-ready JSON tool call examples.
pub fn build_initialize_instructions(cfg: &McpProtocolConfig) -> String {
    let probe_max = cfg.sync_probe_recommended_max_sec;
    format!(
        r#"Polyglot App MCP Server (`{server}`) — Multi-Session & Cross-Device Orchestration Guide

1. ASYNC-FIRST DISPATCH RULE (MANDATORY for `polyglot_send_to_session`)
- Default to asynchronous dispatch (`"waitForTurn": false`).
- Long-running tasks (writing or editing code, debugging, refactoring, building, installing dependencies, running test suites, or multi-step workflows) MUST NEVER set `"waitForTurn": true`. Blocking with `waitForTurn: true` freezes the caller session's entire turn until timeout.
- Only set `"waitForTurn": true` for ultra-short probes or quick factual queries expected to complete in under {probe_max}s (and set a tight `"timeoutSec"`, e.g. {probe_max}).
- For long-running work: dispatch with `"waitForTurn": false`, record the returned `sessionId`, and inspect progress non-blockingly using `polyglot_read_session` (`tailTurns`, `includeToolOutput: false`).

2. PERMISSION SYMMETRY & INHERITANCE (`polyglot_create_session` & `polyglot_send_to_session`)
- Both `polyglot_create_session` and `polyglot_send_to_session` (when `sessionId` is omitted to create a new sibling session) accept the same session-creation parameters: `bypassPermissions`, `agentId`, `workspacePath`, `projectId`, `nodeId`, and `title`.
- `bypassPermissions` semantics & no-escalation security boundary:
  - Pass `false` explicitly to require interactive approvals (downgrading from a bypass-enabled caller is always allowed).
  - Pass `true` explicitly ONLY from a trusted non-session caller or a calling session that already runs with `bypassPermissions: true`. An approval-gated calling session (`bypassPermissions: false`) CANNOT escalate a child session or side branch to `bypassPermissions: true` (rejected with `permission_escalation_denied`).
  - Omit `bypassPermissions` on `polyglot_send_to_session` (implicit session creation) to inherit the calling session's `bypassPermissions` policy (defaults to `false` when no caller session context exists).
  - Omit `bypassPermissions` on `polyglot_create_session` to default to `false`.

3. CROSS-DEVICE ROUTING (`nodeId`)
- Call `polyglot_list_nodes` to discover the local node and online remote nodes connected via the Relay Hub.
- Pass `nodeId` on any `polyglot_*` tool to target a remote node (or `"all"` on `polyglot_list_sessions` / `polyglot_search_sessions`).

4. CANONICAL JSON CALL EXAMPLES
- Async dispatch for long-running coding/build work (RECOMMENDED):
  `polyglot_send_to_session`:
  {{"workspacePath": "/workspace/demo-app", "title": "Fix parser bug", "agentId": "agy", "bypassPermissions": true, "prompt": "Fix the parser bug and run unit tests.", "waitForTurn": false}}
- Non-blocking progress check on a dispatched session:
  `polyglot_read_session`:
  {{"id": "sess_example0001", "tailTurns": 6, "includeToolOutput": false, "includePlan": true}}
- Ultra-short synchronous probe (<{probe_max}s only):
  `polyglot_send_to_session`:
  {{"sessionId": "sess_example0001", "prompt": "Reply with current git branch name only.", "waitForTurn": true, "timeoutSec": {probe_max}}}"#,
        server = POLYGLOT_APP_MCP_SERVER_NAME,
    )
}

/// Builds the canonical 19 cross-platform core orchestration tool definitions (`ADR 0005`, `PLG-77`).
///
/// Every tool except `polyglot_list_nodes` automatically receives the canonical `nodeId` routing
/// property. All operational limits are derived from [`McpProtocolConfig`].
pub fn build_core_tool_definitions(cfg: &McpProtocolConfig) -> Vec<McpToolDefinition> {
    let mut tools = vec![McpToolDefinition {
        name: "polyglot_list_nodes".to_string(),
        description: "List the local Polyglot node and all online remote desktop, mobile, or cloud nodes connected to the Relay Hub along with their platform, projects, and sessions. Use any returned nodeId with other polyglot_* tools to inspect sessions, read diffs, or dispatch work across devices.".to_string(),
        annotations: McpToolAnnotations::read_only(),
        input_schema: json!({
            "type": "object",
            "properties": {}
        }),
    }];

    let base_tools = vec![
        McpToolDefinition {
            name: "polyglot_list_projects".to_string(),
            description: "List registered logical projects along with their discovered Git worktrees, linked workspaces, active workspace path, and session counts on the local node or a target remote node.".to_string(),
            annotations: McpToolAnnotations::read_only(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "refresh": {
                        "type": "boolean",
                        "description": "When true, re-run Git worktree discovery for registered Git projects before returning."
                    }
                }
            }),
        },
        McpToolDefinition {
            name: "polyglot_add_project".to_string(),
            description: "Register a directory as a logical Project (linking automatically to an existing Project when the path is a Git worktree of a registered repository), optionally creating the directory on disk when createIfMissing is true.".to_string(),
            annotations: McpToolAnnotations::idempotent_write(),
            input_schema: json!({
                "type": "object",
                "required": ["path"],
                "properties": {
                    "path": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Absolute directory path to register (leading ~ expands to the user home directory where supported)."
                    },
                    "name": {
                        "type": "string",
                        "description": "Optional display name alias shown in the Projects list."
                    },
                    "createIfMissing": {
                        "type": "boolean",
                        "description": "When true, create the directory on disk if it does not already exist."
                    },
                    "selectActive": {
                        "type": "boolean",
                        "description": "When true, set this directory as the active workspace in the host UI."
                    },
                    "pinned": {
                        "type": "boolean",
                        "description": "When true, pin this project to the top of the Projects list."
                    }
                }
            }),
        },
        McpToolDefinition {
            name: "polyglot_update_project".to_string(),
            description: "Rename a registered project's display alias or toggle its pinned state on the local or target remote node.".to_string(),
            annotations: McpToolAnnotations::idempotent_write(),
            input_schema: json!({
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Registered project ID (or normalized root/worktree path)."
                    },
                    "name": {
                        "type": "string",
                        "description": "New display name alias (pass an empty string to reset to the directory basename)."
                    },
                    "pinned": {
                        "type": "boolean",
                        "description": "Pin (true) or unpin (false) the project."
                    }
                }
            }),
        },
        McpToolDefinition {
            name: "polyglot_remove_project".to_string(),
            description: "Remove a project from Polyglot's sidebar Projects list without deleting any files or worktrees on disk.".to_string(),
            annotations: McpToolAnnotations::idempotent_write(),
            input_schema: json!({
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Registered project ID (or normalized path) to remove from the sidebar."
                    }
                }
            }),
        },
        McpToolDefinition {
            name: "polyglot_list_worktrees".to_string(),
            description: "List all concrete workspaces (main checkout, Git worktrees, and linked workspace folders) belonging to a registered Project.".to_string(),
            annotations: McpToolAnnotations::read_only(),
            input_schema: json!({
                "type": "object",
                "required": ["projectId"],
                "properties": {
                    "projectId": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Owning project ID or directory path."
                    },
                    "refresh": {
                        "type": "boolean",
                        "description": "When true (default), re-query `git worktree list --porcelain` before returning."
                    }
                }
            }),
        },
        McpToolDefinition {
            name: "polyglot_create_worktree".to_string(),
            description: "Create a new Git worktree (or attach a linked non-Git workspace directory when kind=\"linked_folder\") under a registered Project.".to_string(),
            annotations: McpToolAnnotations::non_idempotent_write(false),
            input_schema: json!({
                "type": "object",
                "required": ["projectId"],
                "properties": {
                    "projectId": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Owning project ID or root directory path."
                    },
                    "branch": {
                        "type": "string",
                        "description": "Git branch name to check out or create for the new worktree."
                    },
                    "path": {
                        "type": "string",
                        "description": "Optional target directory path (defaults to sibling `<repo>-<branch>` for Git worktrees; required when kind=\"linked_folder\")."
                    },
                    "baseRef": {
                        "type": "string",
                        "description": "Optional base Git ref or commit SHA when createBranch is true."
                    },
                    "createBranch": {
                        "type": "boolean",
                        "description": "When true (default), pass `-b <branch>` to `git worktree add`."
                    },
                    "selectActive": {
                        "type": "boolean",
                        "description": "When true, select the newly created worktree as the active workspace."
                    },
                    "kind": {
                        "type": "string",
                        "enum": ["worktree", "linked_folder"],
                        "description": "Workspace kind: \"worktree\" (default Git worktree) or \"linked_folder\" to attach a non-Git directory."
                    },
                    "createIfMissing": {
                        "type": "boolean",
                        "description": "When kind=\"linked_folder\", create the directory on disk if it does not yet exist."
                    }
                }
            }),
        },
        McpToolDefinition {
            name: "polyglot_list_sessions".to_string(),
            description: "List Polyglot sessions on the local node, on a specific remote nodeId, or across all online nodes with nodeId=\"all\", with optional projectId, workspacePath, pinned, and limit filters.".to_string(),
            annotations: McpToolAnnotations::read_only(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "projectId": {
                        "type": "string",
                        "description": "Optional project ID filter matching sessions across all worktrees of that project."
                    },
                    "workspacePath": {
                        "type": "string",
                        "description": "Optional exact workspace or worktree directory path filter."
                    },
                    "pinned": {
                        "type": "boolean",
                        "description": "Optional pinned status filter."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Maximum number of sessions to return."
                    }
                }
            }),
        },
        build_create_session_tool(),
        McpToolDefinition {
            name: "polyglot_update_session".to_string(),
            description: "Update a Polyglot session's title, pinned status, workspace directory, or active UI selection.".to_string(),
            annotations: McpToolAnnotations::idempotent_write(),
            input_schema: json!({
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Target Polyglot session ID to update."
                    },
                    "title": {
                        "type": "string",
                        "description": "New custom display title for the session."
                    },
                    "pinned": {
                        "type": "boolean",
                        "description": "Pin (true) or unpin (false) the session."
                    },
                    "workspacePath": {
                        "type": "string",
                        "description": "Workspace/worktree directory to associate with the session (pass empty string to clear)."
                    },
                    "select": {
                        "type": "boolean",
                        "description": "When true, switch the host UI's active view to this session."
                    }
                }
            }),
        },
        McpToolDefinition {
            name: "polyglot_delete_session".to_string(),
            description: "Close and permanently delete a Polyglot session by ID on the local or target remote node.".to_string(),
            annotations: McpToolAnnotations::destructive(),
            input_schema: json!({
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Target Polyglot session ID to delete."
                    }
                }
            }),
        },
        McpToolDefinition {
            name: "polyglot_read_session".to_string(),
            description: "Read bounded transcript entries, active task plan, and optional diff summaries from a Polyglot session by ID. Use this non-blockingly to monitor progress after dispatching async tasks with polyglot_send_to_session.".to_string(),
            annotations: McpToolAnnotations::read_only(),
            input_schema: json!({
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Target Polyglot session ID."
                    },
                    "tailTurns": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": cfg.read_max_tail_turns,
                        "description": format!(
                            "Return the last N user/assistant turns (default {}, max {}; ignored when fromEntry is set).",
                            cfg.read_default_tail_turns, cfg.read_max_tail_turns
                        )
                    },
                    "fromEntry": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Optional 0-based transcript entry offset for forward pagination."
                    },
                    "maxEntries": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": cfg.read_max_max_entries,
                        "description": format!(
                            "Maximum transcript entries to return (default {}, max {}).",
                            cfg.read_default_max_entries, cfg.read_max_max_entries
                        )
                    },
                    "includeThoughts": {
                        "type": "boolean",
                        "description": "Include collapsed agent reasoning blocks (default false)."
                    },
                    "includeToolOutput": {
                        "type": "boolean",
                        "description": "Include truncated tool call and shell outputs (default false)."
                    },
                    "includePlan": {
                        "type": "boolean",
                        "description": "Include the session's current structured task plan (default true)."
                    },
                    "includeDiffs": {
                        "type": "boolean",
                        "description": "Include modified file diff summaries (default false)."
                    },
                    "maxCharsPerEntry": {
                        "type": "integer",
                        "minimum": cfg.read_min_chars_per_entry.min(cfg.read_max_chars_per_entry),
                        "maximum": cfg.read_max_chars_per_entry,
                        "description": format!(
                            "Character cap per returned transcript entry (default {}, range {}..{}).",
                            cfg.read_default_max_chars_per_entry,
                            cfg.read_min_chars_per_entry.min(cfg.read_max_chars_per_entry),
                            cfg.read_max_chars_per_entry
                        )
                    },
                    "scope": {
                        "type": "string",
                        "enum": ["mainline", "branch", "all_active"],
                        "description": "Transcript visibility scope: \"mainline\" (default canonical active mainline), \"branch\" (specific side branch via branchId), or \"all_active\". Detached tombstones are always hidden."
                    },
                    "branchId": {
                        "type": "string",
                        "description": "Target side branch ID when scope is \"branch\"."
                    }
                }
            }),
        },
        McpToolDefinition {
            name: "polyglot_search_sessions".to_string(),
            description: "Full-text search across Polyglot session titles and transcripts locally, on a remote nodeId, or across all online nodes (nodeId=\"all\"), optionally scoped to a projectId.".to_string(),
            annotations: McpToolAnnotations::read_only(),
            input_schema: json!({
                "type": "object",
                "required": ["query"],
                "properties": {
                    "query": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Non-empty search keywords or phrase."
                    },
                    "projectId": {
                        "type": "string",
                        "description": "Optional project ID to restrict matches to sessions belonging to that project (across all worktrees)."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": cfg.search_max_limit,
                        "description": format!(
                            "Maximum matching sessions to return (default {}, max {}).",
                            cfg.search_default_limit, cfg.search_max_limit
                        )
                    },
                    "scope": {
                        "type": "string",
                        "enum": ["mainline", "branch", "all_active"],
                        "description": "Transcript search scope: \"mainline\" (default), \"branch\", or \"all_active\"."
                    },
                    "branchId": {
                        "type": "string",
                        "description": "Optional side branch ID when scope is \"branch\"."
                    }
                }
            }),
        },
        McpToolDefinition {
            name: "polyglot_read_session_diffs".to_string(),
            description: "Read the structured list of file edits/diffs (and optionally bounded oldText/newText contents) produced in a local or remote Polyglot session.".to_string(),
            annotations: McpToolAnnotations::read_only(),
            input_schema: json!({
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Target Polyglot session ID."
                    },
                    "includeContent": {
                        "type": "boolean",
                        "description": "Include bounded oldText/newText file bodies in addition to path and line delta metadata (default false)."
                    },
                    "maxCharsPerDiff": {
                        "type": "integer",
                        "minimum": cfg.diff_min_chars.min(cfg.diff_max_chars),
                        "maximum": cfg.diff_max_chars,
                        "description": format!(
                            "Character cap per oldText/newText field when includeContent is true (default {}, range {}..{}).",
                            cfg.diff_default_max_chars,
                            cfg.diff_min_chars.min(cfg.diff_max_chars),
                            cfg.diff_max_chars
                        )
                    }
                }
            }),
        },
        build_send_to_session_tool(cfg),
        McpToolDefinition {
            name: "polyglot_branch_fanout".to_string(),
            description: format!(
                "Fan out a prompt in parallel to one or more models as isolated attached side branches on the target session (max_fanout_depth = {}). Side branches default to read-only unless a target binds an isolated Git worktree with bypassPermissions=true.",
                cfg.branch_max_fanout_depth
            ),
            annotations: McpToolAnnotations::non_idempotent_write(true),
            input_schema: json!({
                "type": "object",
                "required": ["prompt", "targets"],
                "properties": {
                    "sessionId": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Target Polyglot session ID (defaults to the calling session when invoked via a session-scoped MCP endpoint)."
                    },
                    "prompt": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Prompt text dispatched in parallel to every target model."
                    },
                    "targets": {
                        "type": "array",
                        "minItems": 1,
                        "maxItems": cfg.branch_max_fanout_targets,
                        "description": format!(
                            "Non-empty list of 1-{} target agent profile IDs (strings) or target objects {{agentProfileId, title?, worktreePath?, bypassPermissions?, configOverrides?}}.",
                            cfg.branch_max_fanout_targets
                        ),
                        "items": {
                            "oneOf": [
                                {
                                    "type": "string",
                                    "minLength": 1
                                },
                                {
                                    "type": "object",
                                    "required": ["agentProfileId"],
                                    "properties": {
                                        "agentProfileId": {
                                            "type": "string",
                                            "minLength": 1
                                        },
                                        "title": { "type": "string" },
                                        "worktreePath": { "type": "string" },
                                        "bypassPermissions": { "type": "boolean" },
                                        "configOverrides": { "type": "object" }
                                    }
                                }
                            ]
                        }
                    },
                    "anchorEntryId": {
                        "type": "string",
                        "description": "Optional mainline entry ID to anchor the spawned side branches to."
                    },
                    "autoLand": {
                        "type": "boolean",
                        "description": "When true, auto-land short single-turn replies onto mainline upon completion. Defaults to user settings when both autoLand and returnPolicy are omitted."
                    },
                    "returnPolicy": {
                        "type": "string",
                        "enum": ["direct", "manual", "agent_decided"],
                        "description": "Return policy for spawned side branches: \"direct\" (single-round auto-land) or \"manual\" (isolated side branches where users adopt or agents call polyglot_branch_return; legacy \"agent_decided\" aliases \"manual\")."
                    },
                    "waitForCompletion": {
                        "type": "boolean",
                        "description": "When true, wait until spawned branches finish their initial turn (bounded by timeoutSec) before returning branch previews (default false)."
                    },
                    "timeoutSec": {
                        "type": "integer",
                        "minimum": cfg.branch_wait_min_timeout_sec.min(cfg.branch_wait_max_timeout_sec),
                        "maximum": cfg.branch_wait_max_timeout_sec,
                        "description": format!(
                            "Maximum seconds to wait when waitForCompletion is true (default {}, range {}..{}).",
                            cfg.branch_wait_default_timeout_sec,
                            cfg.branch_wait_min_timeout_sec.min(cfg.branch_wait_max_timeout_sec),
                            cfg.branch_wait_max_timeout_sec
                        )
                    }
                }
            }),
        },
        McpToolDefinition {
            name: "polyglot_branch_return".to_string(),
            description: "Explicitly land a side branch back onto canonical mainline with a concise natural summary message and a transcript index pointer back to the full branch history.".to_string(),
            annotations: McpToolAnnotations::non_idempotent_write(false),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "sessionId": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Owning session ID (defaults to the calling session when invoked via session-scoped MCP)."
                    },
                    "branchId": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Side branch ID to land onto mainline (optional when invoked from a branch-scoped MCP endpoint; defaults to the calling branch)."
                    },
                    "summary": {
                        "type": "string",
                        "description": "Concise natural summary to post onto mainline; omit to land the branch reply directly when within inline threshold."
                    },
                    "disposeUpstream": {
                        "type": "boolean",
                        "description": "When true (default), close and delete the upstream provider branch session if supported."
                    },
                    "switchAdopted": {
                        "type": "boolean",
                        "description": "When true, replace an already-adopted sibling reply at the same anchor in place."
                    }
                }
            }),
        },
        McpToolDefinition {
            name: "polyglot_branch_peek".to_string(),
            description: "Pull active mainline delta entries, sibling landed summary indices, and optional full sibling peer transcript entries strictly on demand.".to_string(),
            annotations: McpToolAnnotations::read_only(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "sessionId": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Owning session ID (defaults to the calling session)."
                    },
                    "branchId": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Optional side branch ID used to compute mainline delta since fork."
                    },
                    "sinceEntryId": {
                        "type": "string",
                        "description": "Optional mainline entry ID cursor to read deltas after."
                    },
                    "includeSiblingSummaries": {
                        "type": "boolean",
                        "description": "When true (default), include landed sibling branch summary indices."
                    },
                    "readBranchId": {
                        "type": "string",
                        "description": "Optional sibling branch ID to inspect full peer transcript entries on demand."
                    }
                }
            }),
        },
        McpToolDefinition {
            name: TOOL_SET_REASONING_EFFORT.to_string(),
            description: "Query or update the live reasoning / thought-level effort config option for a Polyglot session on the local node or a target remote node (Last-Write-Wins). Pass a canonical tier (\"low\", \"medium\", \"high\", \"xhigh\") or an exact value advertised by the session's reasoning config option. Omit \"effort\" to query the current effort and allowed values without mutating state. Disabling / zero-reasoning values (\"none\", \"off\", \"disabled\", \"0\", budget 0) are rejected.".to_string(),
            annotations: McpToolAnnotations::idempotent_write(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "effort": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Optional target reasoning effort: canonical tier (\"low\", \"medium\", \"high\", \"xhigh\") or an exact advertised value from the session's reasoning config option. Omit to query without mutating state. Disabling / zero-reasoning values (\"none\", \"off\", \"disabled\", \"0\", budget 0) are rejected."
                    },
                    "sessionId": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Optional target Polyglot session ID. Defaults to the calling session when invoked from a session-scoped MCP endpoint."
                    }
                }
            }),
        },
    ];

    for mut tool in base_tools {
        inject_node_id_property(&mut tool);
        tools.push(tool);
    }

    tools
}

/// Inserts the shared session-creation parameter definitions so `polyglot_create_session` and
/// `polyglot_send_to_session` (implicit creation path) stay 100% symmetric (`ADR 0005`).
fn insert_shared_session_creation_properties(
    props: &mut Map<String, Value>,
    implicit_sibling_mode: bool,
) {
    let context = if implicit_sibling_mode {
        "when creating a new sibling session (ignored if sessionId is supplied)"
    } else {
        "for the newly created session"
    };

    props.insert(
        "projectId".to_string(),
        json!({
            "type": "string",
            "description": format!("Optional registered project ID {context} (defaults workspacePath to the project rootPath).")
        }),
    );
    props.insert(
        "workspacePath".to_string(),
        json!({
            "type": "string",
            "description": format!("Optional concrete workspace or Git worktree directory path {context}.")
        }),
    );
    props.insert(
        "agentId".to_string(),
        json!({
            "type": "string",
            "description": format!("Optional ACP agent profile ID {context} (defaults to the host's configured default agent).")
        }),
    );
    props.insert(
        "title".to_string(),
        json!({
            "type": "string",
            "description": format!("Optional initial session title {context}.")
        }),
    );

    let bypass_desc = if implicit_sibling_mode {
        "Optional permission bypass setting when creating a new sibling session (ignored if sessionId is supplied). Pass false to require interactive approvals, or true when authorized (only trusted non-session callers or callers already running with bypassPermissions=true may set true; non-bypass sessions cannot escalate). When omitted, inherits the calling session's bypassPermissions policy (falling back to false if no caller context exists)."
    } else {
        "Optional permission bypass flag for the newly created session. Pass false (default) to require interactive permission approvals, or true when authorized (non-bypass calling sessions cannot escalate to bypassPermissions=true)."
    };
    props.insert(
        "bypassPermissions".to_string(),
        json!({
            "type": "boolean",
            "description": bypass_desc
        }),
    );
}

fn build_create_session_tool() -> McpToolDefinition {
    let mut props = Map::new();
    insert_shared_session_creation_properties(&mut props, false);
    props.insert(
        "select".to_string(),
        json!({
            "type": "boolean",
            "description": "When true (default), make the newly created session active in the host UI."
        }),
    );
    props.insert(
        "createFolderIfMissing".to_string(),
        json!({
            "type": "boolean",
            "description": "When true and workspacePath is provided, create and register the directory on disk if it does not already exist."
        }),
    );

    McpToolDefinition {
        name: "polyglot_create_session".to_string(),
        description: "Create and optionally select a new Polyglot session attached to a Project root or specific worktree/workspace directory on the local or target remote node.".to_string(),
        annotations: McpToolAnnotations::non_idempotent_write(false),
        input_schema: json!({
            "type": "object",
            "properties": props
        }),
    }
}

fn build_send_to_session_tool(cfg: &McpProtocolConfig) -> McpToolDefinition {
    let probe_max = cfg.sync_probe_recommended_max_sec;
    let mut props = Map::new();
    props.insert(
        "sessionId".to_string(),
        json!({
            "type": "string",
            "minLength": 1,
            "description": "Existing target Polyglot session ID. Omit to implicitly create a new sibling session using workspacePath/projectId/agentId/title/bypassPermissions."
        }),
    );
    insert_shared_session_creation_properties(&mut props, true);
    props.insert(
        "prompt".to_string(),
        json!({
            "type": "string",
            "minLength": 1,
            "description": "Non-empty prompt text to dispatch to the target session."
        }),
    );
    props.insert(
        "waitForTurn".to_string(),
        json!({
            "type": "boolean",
            "description": format!(
                "ASYNC-FIRST RULE (default false): MUST NOT be set to true for long-running tasks (coding, debugging, builds, installs, test runs, or multi-step workflows) because it blocks the caller's entire turn until timeout. Use waitForTurn=true ONLY for ultra-short probes expected to finish in <{probe_max}s. For all long-running tasks, pass waitForTurn=false and monitor progress non-blockingly via polyglot_read_session."
            )
        }),
    );
    props.insert(
        "timeoutSec".to_string(),
        json!({
            "type": "integer",
            "minimum": cfg.send_wait_min_timeout_sec,
            "maximum": cfg.send_wait_max_timeout_sec,
            "description": format!(
                "Maximum seconds to block when waitForTurn is true (default {}, range {}..{}). For allowed <{probe_max}s synchronous probes, pass a tight timeout such as {probe_max}; never raise timeoutSec to synchronously wait on long-running tasks—use waitForTurn=false with polyglot_read_session instead.",
                cfg.send_wait_default_timeout_sec,
                cfg.send_wait_min_timeout_sec,
                cfg.send_wait_max_timeout_sec
            )
        }),
    );
    props.insert(
        "queueIfBusy".to_string(),
        json!({
            "type": "boolean",
            "description": "When true (default), enqueue the prompt FIFO if the target session is currently busy instead of returning a busy conflict error."
        }),
    );
    props.insert(
        "select".to_string(),
        json!({
            "type": "boolean",
            "description": "When true, switch the host UI's active view to the target session (default false)."
        }),
    );

    McpToolDefinition {
        name: "polyglot_send_to_session".to_string(),
        description: format!(
            "Dispatch a prompt to an existing local/remote Polyglot session (or omit sessionId to implicitly create a new sibling session with symmetric creation options including bypassPermissions). Async-first: always pass waitForTurn=false for long-running work and inspect progress via polyglot_read_session; reserve waitForTurn=true strictly for <{probe_max}s probes."
        ),
        annotations: McpToolAnnotations::non_idempotent_write(true),
        input_schema: json!({
            "type": "object",
            "required": ["prompt"],
            "properties": props
        }),
    }
}

fn inject_node_id_property(tool: &mut McpToolDefinition) {
    let Some(schema_obj) = tool.input_schema.as_object_mut() else {
        return;
    };
    let props = schema_obj
        .entry("properties".to_string())
        .or_insert_with(|| Value::Object(Map::new()));
    let Some(props_obj) = props.as_object_mut() else {
        return;
    };
    props_obj.insert(
        "nodeId".to_string(),
        json!({
            "type": "string",
            "description": "Optional Polyglot node ID (from polyglot_list_nodes). Omit (or pass the local node ID) to run locally; pass a remote nodeId to forward over the Relay Hub (or \"all\" on polyglot_list_sessions / polyglot_search_sessions)."
        }),
    );
}

/// Builds the canonical `update_plan` tool definition served by the independent `polyglot_plan`
/// MCP server (`ADR 0005`, `PLG-77`).
///
/// Kept intentionally separate from `polyglot_app` core tools so side branches continue to strip
/// `polyglot_plan` cleanly without interfering with mainline plan checklists.
pub fn build_plan_tool_definition() -> McpToolDefinition {
    McpToolDefinition {
        name: TOOL_UPDATE_PLAN.to_string(),
        description: "Update the user-visible Polyglot execution plan checklist for the current task. Always pass the full ordered list of steps with their current status.".to_string(),
        annotations: McpToolAnnotations::read_only(),
        input_schema: json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["steps"],
            "properties": {
                "steps": {
                    "type": "array",
                    "minItems": 1,
                    "description": "Full ordered list of steps (typically 3 to 10 concise imperative items).",
                    "items": {
                        "type": "object",
                        "additionalProperties": false,
                        "required": ["title", "status"],
                        "properties": {
                            "title": {
                                "type": "string",
                                "minLength": 1,
                                "description": "Concise imperative step title (2-8 words)."
                            },
                            "status": {
                                "type": "string",
                                "enum": [
                                    "pending",
                                    "in_progress",
                                    "completed",
                                    "skipped",
                                    "failed"
                                ],
                                "description": "Current execution status of the step."
                            }
                        }
                    }
                }
            }
        }),
    }
}

/// Builds the independent `polyglot_plan` MCP server specification (`ADR 0005`, `PLG-77`).
pub fn build_plan_server_spec() -> McpPlanServerSpec {
    McpPlanServerSpec {
        server_name: POLYGLOT_PLAN_MCP_SERVER_NAME.to_string(),
        tool_name: TOOL_UPDATE_PLAN.to_string(),
        instructions: PLAN_PROTOCOL_INSTRUCTION.to_string(),
        tools: vec![build_plan_tool_definition()],
    }
}

/// Deterministically validates `polyglot_plan:update_plan` arguments against the canonical schema
/// (`ADR 0005`, `PLG-77`).
pub fn validate_plan_tool_arguments(
    args: &Map<String, Value>,
) -> Result<(), ArgumentValidationError> {
    let tool = build_plan_tool_definition();
    validate_tool_arguments(&tool.input_schema, args)
}

/// Builds the canonical `<polyglot_branch_protocol>` mainline system instruction rendered with
/// [`McpProtocolConfig`] bounds and optional available agent IDs (`ADR 0007`, `PLG-77`).
///
/// When `available_agent_ids` is empty (e.g. inside the host-neutral protocol spec export),
/// `{available_agents}` is preserved as a template placeholder for hosts to substitute per session.
pub fn build_mainline_branch_system_instruction(
    cfg: &McpProtocolConfig,
    available_agent_ids: &[&str],
) -> String {
    let mut deduped = Vec::new();
    for raw in available_agent_ids {
        let trimmed = raw.trim();
        if !trimmed.is_empty() && !deduped.contains(&trimmed) {
            deduped.push(trimmed);
        }
    }
    let agents_replacement = if deduped.is_empty() {
        "{available_agents}".to_string()
    } else {
        deduped.join(", ")
    };

    MAINLINE_BRANCH_SYSTEM_INSTRUCTION_TEMPLATE
        .replace(
            "{max_fanout_targets}",
            &cfg.branch_max_fanout_targets.to_string(),
        )
        .replace("{available_agents}", &agents_replacement)
        .replace(
            "{max_fanout_depth}",
            &cfg.branch_max_fanout_depth.to_string(),
        )
}

/// Builds the complete serializable [`McpProtocolSpec`] exported over FFI/SDK (`ADR 0005`, `PLG-77`).
pub fn build_protocol_spec(cfg: &McpProtocolConfig) -> McpProtocolSpec {
    McpProtocolSpec {
        server_name: POLYGLOT_APP_MCP_SERVER_NAME.to_string(),
        default_protocol_version: cfg.default_protocol_version.clone(),
        instructions: build_initialize_instructions(cfg),
        core_tools: build_core_tool_definitions(cfg),
        standard_extension_tools: standard_extension_tool_catalog_with_config(&cfg.external_mcp),
        plan_server: build_plan_server_spec(),
        plan_protocol_instruction: PLAN_PROTOCOL_INSTRUCTION.to_string(),
        mainline_branch_system_instruction: build_mainline_branch_system_instruction(cfg, &[]),
    }
}

/// Assembled tool registry combining the 19 canonical core tools with optional host-mounted
/// extension tools while guaranteeing collision-free ownership (`ADR 0005`, `PLG-77`).
///
/// Origin: `PolyglotMcpServer` tool catalog management.
/// Purpose / invariant: Core tools always retain authoritative ownership of their canonical names
/// and legacy aliases; host extensions cannot shadow core tools or duplicate each other.
#[derive(Debug, Clone)]
pub struct McpToolRegistry {
    core_tools: Vec<McpToolDefinition>,
    core_index: BTreeMap<String, usize>,
    extension_tools: Vec<McpToolDefinition>,
    extension_index: BTreeMap<String, usize>,
}

impl McpToolRegistry {
    /// Builds a validated registry from `cfg` and optional host extension tool definitions.
    pub fn new(
        cfg: &McpProtocolConfig,
        extension_tools: Vec<McpToolDefinition>,
    ) -> Result<Self, McpRegistryError> {
        let core_tools = build_core_tool_definitions(cfg);
        let mut core_index = BTreeMap::new();
        for (idx, tool) in core_tools.iter().enumerate() {
            core_index.insert(tool.name.clone(), idx);
        }

        let mut seen_extensions = BTreeSet::new();
        let mut validated_extensions = Vec::with_capacity(extension_tools.len());
        let mut extension_index = BTreeMap::new();

        for tool in extension_tools {
            let trimmed = tool.name.trim();
            if trimmed.is_empty() {
                return Err(McpRegistryError::EmptyExtensionToolName);
            }
            if resolve_canonical_core_tool_name(trimmed).is_some() {
                return Err(McpRegistryError::CoreToolCollision(trimmed.to_string()));
            }
            if !seen_extensions.insert(trimmed.to_string()) {
                return Err(McpRegistryError::DuplicateExtensionTool(
                    trimmed.to_string(),
                ));
            }
            let idx = validated_extensions.len();
            extension_index.insert(trimmed.to_string(), idx);
            validated_extensions.push(tool);
        }

        Ok(Self {
            core_tools,
            core_index,
            extension_tools: validated_extensions,
            extension_index,
        })
    }

    /// Returns all advertised tools in deterministic order (core tools followed by host extensions).
    pub fn all_tools(&self) -> Vec<McpToolDefinition> {
        let mut out = Vec::with_capacity(self.core_tools.len() + self.extension_tools.len());
        out.extend(self.core_tools.iter().cloned());
        out.extend(self.extension_tools.iter().cloned());
        out
    }

    /// Returns the 19 canonical core tools only.
    pub fn core_tools(&self) -> &[McpToolDefinition] {
        &self.core_tools
    }

    /// Returns the registered host extension tools only.
    pub fn extension_tools(&self) -> &[McpToolDefinition] {
        &self.extension_tools
    }

    /// Looks up a canonical core tool definition by name (resolving legacy aliases).
    pub fn lookup_core(&self, raw_name: &str) -> Option<&McpToolDefinition> {
        let canonical = resolve_canonical_core_tool_name(raw_name)?;
        self.core_index
            .get(canonical)
            .and_then(|&idx| self.core_tools.get(idx))
    }

    /// Looks up a host extension tool definition by exact name.
    pub fn lookup_extension(&self, raw_name: &str) -> Option<&McpToolDefinition> {
        self.extension_index
            .get(raw_name.trim())
            .and_then(|&idx| self.extension_tools.get(idx))
    }

    /// Looks up any registered tool (core or host extension).
    pub fn lookup_any(&self, raw_name: &str) -> Option<&McpToolDefinition> {
        self.lookup_core(raw_name)
            .or_else(|| self.lookup_extension(raw_name))
    }
}
