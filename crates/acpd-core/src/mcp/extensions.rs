//! Opt-in standard host extension tool schema definitions (`ADR 0005`, `ADR 0016`).
//!
//! These tools cover host-local UI presentation (`polyglot_set_cot_visibility`,
//! `polyglot_set_ui_mode`) and Primary Knowledge Authority taxonomy curation
//! (`polyglot_taxonomy_*`) rather than headless session orchestration, so they are intentionally
//! excluded from the core `polyglot_app` toolset and mounted explicitly by hosts (Desktop, Mobile
//! PDA, Web) through [`crate::mcp::HostExtensionBridge`].
//!
//! - **Upstream callers:** Desktop/Mobile hosts, `acpd-ffi` (`acpd_mcp_protocol_spec_json`), and
//!   protocol contract tests (`tests/mcp_contract.rs`, `tests/knowledge_contract.rs`).
//! - **Downstream callees:** `crate::mcp::types`.

use std::collections::BTreeMap;

use serde_json::json;

use super::types::{McpToolAnnotations, McpToolDefinition};

/// Canonical tool name for toggling UI chain-of-thought visibility (`ADR 0005`).
pub const TOOL_SET_COT_VISIBILITY: &str = "polyglot_set_cot_visibility";

/// Canonical tool name for switching Mobile/UI global interface mode (`ADR 0005`).
pub const TOOL_SET_UI_MODE: &str = "polyglot_set_ui_mode";

/// Canonical tool name for inspecting active folders, policies, and low-cardinality tags (`ADR 0016`).
pub const TOOL_TAXONOMY_CATALOG: &str = "polyglot_taxonomy_catalog";

/// Canonical tool name for listing sessions filtered by logical folder, tag, or time window (`ADR 0016`).
pub const TOOL_TAXONOMY_LIST_SESSIONS: &str = "polyglot_taxonomy_list_sessions";

/// Canonical tool name for filing/tagging a session overlay and updating its 1-line digest (`ADR 0016`).
pub const TOOL_TAXONOMY_FILE_SESSION: &str = "polyglot_taxonomy_file_session";

/// Canonical tool name for creating, updating, or archiving a logical topic folder (`ADR 0016`).
pub const TOOL_TAXONOMY_UPSERT_FOLDER: &str = "polyglot_taxonomy_upsert_folder";

/// Canonical tool name for running dry-run evaluation, applying, or undoing taxonomy compaction (`ADR 0016`).
pub const TOOL_TAXONOMY_COMPACT: &str = "polyglot_taxonomy_compact";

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

/// Standard host extension schema for `polyglot_taxonomy_catalog` (`ADR 0016`).
///
/// Returns the compact active folder catalog, folder policies, low-cardinality canonical tags,
/// and alias map so agents pick existing taxonomy terms before proposing new ones.
fn taxonomy_catalog_extension_tool() -> McpToolDefinition {
    McpToolDefinition {
        name: TOOL_TAXONOMY_CATALOG.to_string(),
        description: "Inspect the current tenant's active logical topic folders (with scope, retention, autoFile, radarEligible policies and anchor tags), canonical low-cardinality tags (usage count, lastUsedAtMs, status), tag aliases, and current revision. Returns a compact token-bounded catalog (< 500 tokens typical) so agents reuse existing folders and canonical tags before proposing new ones.".to_string(),
        annotations: McpToolAnnotations::read_only(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "includeArchived": {
                    "type": "boolean",
                    "description": "When true, include archived topic folders in the returned catalog. Defaults to false."
                },
                "includePruned": {
                    "type": "boolean",
                    "description": "When true, include pruned historical tags alongside active canonical tags. Defaults to false."
                },
                "nodeId": {
                    "type": "string",
                    "description": "Optional target Primary Knowledge Authority node ID (from polyglot_list_nodes). Omit to query the local knowledge authority."
                }
            }
        }),
    }
}

/// Standard host extension schema for `polyglot_taxonomy_list_sessions` (`ADR 0016`).
fn taxonomy_list_sessions_extension_tool() -> McpToolDefinition {
    McpToolDefinition {
        name: TOOL_TAXONOMY_LIST_SESSIONS.to_string(),
        description: "List cross-node session taxonomy overlays filtered by logical topic folder, canonical tag (aliases are transparently folded), folder retention state, or recent time window. Returns each session's SourceAnchor (nodeId, sessionId), folderId, topicTags, 1-line digestSummary, and userPinned flag.".to_string(),
        annotations: McpToolAnnotations::read_only(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "folderId": {
                    "type": "string",
                    "description": "Optional logical topic folder ID to filter by. Use \"__inbox__\" to list unfiled Inbox sessions."
                },
                "tag": {
                    "type": "string",
                    "description": "Optional tag name or alias to filter by; known aliases are automatically resolved to their canonical tag ID."
                },
                "retention": {
                    "type": "string",
                    "enum": ["active", "parked", "archived"],
                    "description": "Optional folder retention filter (\"active\", \"parked\", or \"archived\")."
                },
                "sinceMs": {
                    "type": "integer",
                    "minimum": 0,
                    "description": "Optional UTC epoch milliseconds lower bound on session overlay updatedAtMs."
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 200,
                    "description": "Maximum number of session overlays to return (1..=200, default 50)."
                },
                "nodeId": {
                    "type": "string",
                    "description": "Optional target Primary Knowledge Authority node ID. Omit to query the local knowledge authority."
                }
            }
        }),
    }
}

/// Standard host extension schema for `polyglot_taxonomy_file_session` (`ADR 0016`).
fn taxonomy_file_session_extension_tool() -> McpToolDefinition {
    McpToolDefinition {
        name: TOOL_TAXONOMY_FILE_SESSION.to_string(),
        description: "File a session into a logical topic folder, attach canonical low-cardinality tags (max 5 tags per session; aliases fold transparently), and update its 1-line digest summary (<= 140 chars). Respects human authority: when userPinned=true, automated agent calls cannot overwrite folderId or unpin the session.".to_string(),
        annotations: McpToolAnnotations::idempotent_write(),
        input_schema: json!({
            "type": "object",
            "required": ["sessionId"],
            "properties": {
                "sessionId": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Target session ID to file or tag."
                },
                "sourceNodeId": {
                    "type": "string",
                    "description": "Node ID hosting the target session (part of SourceAnchor). Defaults to the local node ID when omitted."
                },
                "folderId": {
                    "type": "string",
                    "description": "Target logical topic folder ID. Omit to keep current folder assignment unchanged, or pass empty string to return the session to Inbox."
                },
                "tags": {
                    "type": "array",
                    "maxItems": 5,
                    "items": {
                        "type": "string",
                        "minLength": 1
                    },
                    "description": "Existing canonical tag names or aliases to attach (aliases fold transparently; capped at 5 tags per session)."
                },
                "proposeNewTags": {
                    "type": "array",
                    "maxItems": 2,
                    "items": {
                        "type": "string",
                        "minLength": 1
                    },
                    "description": "Optional brand-new tag names proposed when no existing canonical tag fits (hard cap of 2 new tag proposals per call)."
                },
                "digestSummary": {
                    "type": "string",
                    "maxLength": 140,
                    "description": "Optional 1-line glanceable session digest summary (<= 140 characters) surfaced in the Active Context Radar and folder views."
                },
                "userPinned": {
                    "type": "boolean",
                    "description": "Optional pin flag protecting the session's folder assignment from automated recategorization."
                },
                "nodeId": {
                    "type": "string",
                    "description": "Optional target Primary Knowledge Authority node ID. Omit to apply via the local knowledge authority."
                }
            }
        }),
    }
}

/// Standard host extension schema for `polyglot_taxonomy_upsert_folder` (`ADR 0016`).
fn taxonomy_upsert_folder_extension_tool() -> McpToolDefinition {
    McpToolDefinition {
        name: TOOL_TAXONOMY_UPSERT_FOLDER.to_string(),
        description: "Create, update, or archive a logical topic folder with explicit isolation/retention policy and anchor tags. Enforces the active folder soft cap (24 active folders) to preserve visual glanceability across Desktop and Mobile.".to_string(),
        annotations: McpToolAnnotations::idempotent_write(),
        input_schema: json!({
            "type": "object",
            "required": ["name"],
            "properties": {
                "folderId": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Existing folder ID to update. Omit to create a new logical topic folder."
                },
                "name": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Human-readable folder display name (short, glanceable title without cryptic IDs)."
                },
                "icon": {
                    "type": "string",
                    "description": "Optional semantic icon token (e.g. \"sports_tennis\", \"code\", \"book\")."
                },
                "colorToken": {
                    "type": "string",
                    "description": "Optional theme palette token (e.g. \"amber\", \"cyan\", \"violet\")."
                },
                "scope": {
                    "type": "string",
                    "enum": ["isolated", "personalMesh"],
                    "description": "Cross-session context policy: \"isolated\" blocks cross-session radar bleed; \"personalMesh\" allows 1-line digest sharing across personal nodes."
                },
                "retention": {
                    "type": "string",
                    "enum": ["active", "parked", "archived"],
                    "description": "Folder lifecycle state: \"active\" (top-level), \"parked\" (collapsed), or \"archived\" (soft-archived without deleting underlying sessions)."
                },
                "autoFile": {
                    "type": "boolean",
                    "description": "When true, agents may automatically file matching sessions into this folder."
                },
                "radarEligible": {
                    "type": "boolean",
                    "description": "When true (and scope is \"personalMesh\"), sessions in this folder may contribute 1-line digests to the Active Context Radar."
                },
                "anchorTags": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "minLength": 1
                    },
                    "description": "Canonical tag names or IDs associated with this folder for automatic filing and Inbox promotion."
                },
                "nodeId": {
                    "type": "string",
                    "description": "Optional target Primary Knowledge Authority node ID. Omit to apply locally."
                }
            }
        }),
    }
}

/// Standard host extension schema for `polyglot_taxonomy_compact` (`ADR 0016`).
fn taxonomy_compact_extension_tool() -> McpToolDefinition {
    McpToolDefinition {
        name: TOOL_TAXONOMY_COMPACT.to_string(),
        description: "Run deterministic taxonomy compaction (synonym folding into TagAlias, 30-day cold single-use orphan tag pruning, and Inbox tag-cluster folder promotion), preview compaction proposals in dryRun evaluation mode, or undo a previously applied compaction patch by patchId.".to_string(),
        annotations: McpToolAnnotations::idempotent_write(),
        input_schema: json!({
            "type": "object",
            "required": ["mode"],
            "properties": {
                "mode": {
                    "type": "string",
                    "enum": ["dryRun", "apply", "undo"],
                    "description": "Compaction action: \"dryRun\" evaluates and returns a CompactionEvalReport without mutating state; \"apply\" commits a reversible autoWithUndo patch guarded by expectedRev CAS; \"undo\" reverts a prior patchId."
                },
                "expectedRev": {
                    "type": "integer",
                    "minimum": 0,
                    "description": "Optimistic CAS revision guard for mode=\"apply\"; if the Primary Knowledge Authority advanced past expectedRev, commit fails cleanly with conflictCode=\"compaction_stale\"."
                },
                "undoPatchId": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Target curation patchId to revert when mode=\"undo\"."
                },
                "synonymMerges": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "required": ["aliasNormalized", "canonicalTagId"],
                        "properties": {
                            "aliasNormalized": {
                                "type": "string",
                                "minLength": 1,
                                "description": "Normalized synonym tag string to fold into canonicalTagId."
                            },
                            "canonicalTagId": {
                                "type": "string",
                                "minLength": 1,
                                "description": "Target canonical tag ID that absorbs aliasNormalized."
                            },
                            "reason": {
                                "type": "string",
                                "description": "Optional human-readable merge rationale recorded in TagAlias."
                            }
                        }
                    },
                    "description": "Optional explicit alias-to-canonical tag merges proposed during compaction."
                },
                "nodeId": {
                    "type": "string",
                    "description": "Optional target Primary Knowledge Authority node ID. Omit to execute on the local knowledge authority."
                }
            }
        }),
    }
}

/// Returns the 5 ADR 0016 taxonomy host extension tool definitions in deterministic order.
pub fn taxonomy_extension_tools() -> Vec<McpToolDefinition> {
    vec![
        taxonomy_catalog_extension_tool(),
        taxonomy_list_sessions_extension_tool(),
        taxonomy_file_session_extension_tool(),
        taxonomy_upsert_folder_extension_tool(),
        taxonomy_compact_extension_tool(),
    ]
}

/// Returns all opt-in first-party host extension tool definitions keyed by tool name (`ADR 0005`, `ADR 0016`).
pub fn standard_extension_tool_catalog() -> BTreeMap<String, McpToolDefinition> {
    let mut map = BTreeMap::new();
    let cot = cot_visibility_extension_tool();
    map.insert(cot.name.clone(), cot);
    let ui_mode = ui_mode_extension_tool();
    map.insert(ui_mode.name.clone(), ui_mode);
    for tool in taxonomy_extension_tools() {
        map.insert(tool.name.clone(), tool);
    }
    map
}
