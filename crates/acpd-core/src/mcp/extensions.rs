//! Opt-in standard host extension tool schema definitions (`ADR 0005`, `ADR 0016`, `PLG-8`, `PLG-9`).
//!
//! These tools cover host-local UI presentation (`polyglot_set_cot_visibility`,
//! `polyglot_set_ui_mode`), Primary Knowledge Authority Stage 1 taxonomy curation
//! (`polyglot_taxonomy_*`), Stage 2 Wave 4B Knowledge Base capture/retrieval/consolidation
//! (`polyglot_kb_*`), and `PLG-8` / `PLG-9` external MCP gateway discovery, invocation, and
//! host-controlled metadata configuration (`polyglot_external_mcp_search`,
//! `polyglot_external_mcp_call`, `polyglot_external_mcp_configure`) rather than headless session
//! orchestration, so they are intentionally excluded from the core `polyglot_app` toolset and
//! mounted explicitly by hosts (Desktop, Mobile PDA, Web) through
//! [`crate::mcp::HostExtensionBridge`].
//!
//! - **Upstream callers:** Desktop/Mobile hosts, `acpd-ffi` (`acpd_mcp_protocol_spec_json`), and
//!   protocol contract tests (`tests/mcp_contract.rs`, `tests/knowledge_contract.rs`).
//! - **Downstream callees:** `crate::mcp::types`.

use std::collections::BTreeMap;

use serde_json::json;

use crate::config::ExternalMcpBridgeConfig;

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

/// Canonical tool name for capturing or updating an atomic `KnowledgeCard` or Auto-MOC (`ADR 0016` Stage 2).
pub const TOOL_KB_CRYSTALLIZE: &str = "polyglot_kb_crystallize";

/// Canonical tool name for bounded local FTS5 + tag search across Knowledge Cards (`ADR 0016` Stage 2).
pub const TOOL_KB_SEARCH: &str = "polyglot_kb_search";

/// Canonical tool name for reading a single Knowledge Card with optional edges and anchors (`ADR 0016` Stage 2).
pub const TOOL_KB_READ: &str = "polyglot_kb_read";

/// Canonical tool name for creating or soft-deleting reversible typed Knowledge Graph edges (`ADR 0016` Stage 2).
pub const TOOL_KB_LINK_EDGE: &str = "polyglot_kb_link_edge";

/// Canonical tool name for O(1) two-stage KB consolidation / Auto-MOC synthesis and undo (`ADR 0016` Stage 2).
pub const TOOL_KB_CONSOLIDATE: &str = "polyglot_kb_consolidate";

/// Canonical tool name for on-demand external MCP tool discovery via `polyglot-keyring` (`PLG-8`).
pub const TOOL_EXTERNAL_MCP_SEARCH: &str = "polyglot_external_mcp_search";

/// Canonical tool name for last-hop external MCP tool invocation via `polyglot-keyring` (`PLG-8`).
pub const TOOL_EXTERNAL_MCP_CALL: &str = "polyglot_external_mcp_call";

/// Canonical tool name for host-controlled external MCP connector metadata configuration (`PLG-9`).
pub const TOOL_EXTERNAL_MCP_CONFIGURE: &str = "polyglot_external_mcp_configure";

// ADR 0016 Stage 2 protocol schema bounds (mirrored in `spec/knowledge-v1.schema.json`).
const KB_MAX_IDENTIFIER_LEN: usize = 128;
const KB_MAX_TITLE_LEN: usize = 160;
const KB_MAX_SUMMARY_LEN: usize = 4000;
const KB_MAX_ENTITY_LEN: usize = 160;
const KB_MAX_ENTITIES: usize = 32;
const KB_MAX_TAG_LEN: usize = 64;
const KB_MAX_TAGS_PER_CARD: usize = 5;
const KB_MAX_ANCHORS_PER_CARD: usize = 24;
const KB_MAX_SEARCH_QUERY_LEN: usize = 512;
const KB_MAX_SEARCH_LIMIT: usize = 50;
const KB_MAX_REASON_LEN: usize = 280;
const KB_MAX_CONSOLIDATE_CANDIDATES: usize = 25;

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

/// Standard host extension schema for `polyglot_kb_crystallize` (`ADR 0016` Stage 2).
///
/// Origin: ADR 0016 Stage 2 symmetric Human + Agent capture (`polyglot_kb_*`).
/// Purpose / invariant: Captures or updates a grounded `KnowledgeCard` (`atomic` or `moc`) with
/// verbatim technical `entities[]`, capped canonical `topicTags[]` (`<= 5`), and explicit
/// `SourceAnchor` coordinates (`nodeId`, `sessionId`, optional `entryId`) while rejecting
/// undeclared fields.
fn kb_crystallize_extension_tool() -> McpToolDefinition {
    McpToolDefinition {
        name: TOOL_KB_CRYSTALLIZE.to_string(),
        description: "Capture or update an atomic KnowledgeCard (verified conclusion, decision, or root cause) or synthesized Auto-MOC card in the Primary Knowledge Authority. Preserves verbatim technical entities[] for FTS5 grounding, caps topicTags[] at 5 canonical tags (aliases fold transparently), attaches exact SourceAnchor back-links (nodeId, sessionId, optional entryId), and respects userPinned protection.".to_string(),
        annotations: McpToolAnnotations::idempotent_write(),
        input_schema: json!({
            "type": "object",
            "required": ["title", "summary"],
            "additionalProperties": false,
            "properties": {
                "cardId": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_IDENTIFIER_LEN,
                    "description": "Optional existing KnowledgeCard ID to update in place. Omit to crystallize a new card."
                },
                "title": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_TITLE_LEN,
                    "description": "Concise, glanceable card headline summarizing the distilled takeaway (1..=160 characters)."
                },
                "summary": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_SUMMARY_LEN,
                    "description": "Distilled card body preserving exact technical reasoning (1..=4000 characters). For cardKind=\"moc\", every bullet must cite at least one valid [#card_id]."
                },
                "entities": {
                    "type": "array",
                    "maxItems": KB_MAX_ENTITIES,
                    "items": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": KB_MAX_ENTITY_LEN
                    },
                    "description": "Optional verbatim technical tokens (symbol names, error codes, CLI flags, API routes, file paths) indexed by FTS5 to prevent summary decay (max 32 items)."
                },
                "topicTags": {
                    "type": "array",
                    "maxItems": KB_MAX_TAGS_PER_CARD,
                    "items": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": KB_MAX_TAG_LEN
                    },
                    "description": "Optional canonical low-cardinality tag names or aliases (aliases fold transparently; hard cap of 5 tags per card)."
                },
                "folderId": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_IDENTIFIER_LEN,
                    "description": "Optional logical topic folder ID (Space). Omit to leave the card in Inbox or preserve its current folder on update."
                },
                "anchors": {
                    "type": "array",
                    "maxItems": KB_MAX_ANCHORS_PER_CARD,
                    "items": {
                        "type": "object",
                        "required": ["nodeId", "sessionId"],
                        "additionalProperties": false,
                        "properties": {
                            "nodeId": {
                                "type": "string",
                                "minLength": 1,
                                "maxLength": KB_MAX_IDENTIFIER_LEN,
                                "description": "Polyglot node ID hosting the originating session."
                            },
                            "sessionId": {
                                "type": "string",
                                "minLength": 1,
                                "maxLength": KB_MAX_IDENTIFIER_LEN,
                                "description": "Originating session ID providing provenance evidence."
                            },
                            "entryId": {
                                "type": "string",
                                "minLength": 1,
                                "maxLength": KB_MAX_IDENTIFIER_LEN,
                                "description": "Optional specific transcript entry ID for one-tap jump portal precision."
                            }
                        }
                    },
                    "description": "SourceAnchor coordinates (up to 24) linking this card back to immutable originating session evidence. Must contain at least 1 anchor when cardKind is \"atomic\" (or omitted); may be omitted or empty for cardKind=\"moc\" grounded via [#card_id] citations."
                },
                "scope": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_IDENTIFIER_LEN,
                    "description": "Optional environment or context scope identifier (e.g. \"acme-demo-v1\", \"android-pda\") used to prevent false cross-context supersedence."
                },
                "userPinned": {
                    "type": "boolean",
                    "description": "Optional lock flag protecting the card from automated agent/librarian edits or consolidation rewrites."
                },
                "cardKind": {
                    "type": "string",
                    "enum": ["atomic", "moc"],
                    "description": "Optional card classification: \"atomic\" (default, single distilled insight) or \"moc\" (Map of Content hub citing member cards)."
                },
                "nodeId": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_IDENTIFIER_LEN,
                    "description": "Optional target Primary Knowledge Authority node ID (from polyglot_list_nodes). Omit to apply via the local knowledge authority."
                }
            }
        }),
    }
}

/// Standard host extension schema for `polyglot_kb_search` (`ADR 0016` Stage 2).
///
/// Origin: ADR 0016 Stage 2 bounded local FTS5 + tag retrieval.
/// Purpose / invariant: Enforces bounded result limits (`1..=50`) and tag filter cardinality (`<= 5`)
/// so retrieval remains sub-5 ms and O(1)-token-bounded regardless of KB size.
fn kb_search_extension_tool() -> McpToolDefinition {
    McpToolDefinition {
        name: TOOL_KB_SEARCH.to_string(),
        description: "Run bounded local FTS5 full-text and canonical tag search across KnowledgeCards (atomic cards and Auto-MOCs). Matches titles, summaries, and verbatim technical entities[] without scanning full transcripts.".to_string(),
        annotations: McpToolAnnotations::read_only(),
        input_schema: json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "query": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_SEARCH_QUERY_LEN,
                    "description": "Optional FTS5 search query matched against card titles, summaries, and verbatim technical entities[] (1..=512 characters)."
                },
                "folderId": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_IDENTIFIER_LEN,
                    "description": "Optional logical topic folder ID filter. Use \"__inbox__\" to restrict search to unfiled cards."
                },
                "tags": {
                    "type": "array",
                    "maxItems": KB_MAX_TAGS_PER_CARD,
                    "items": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": KB_MAX_TAG_LEN
                    },
                    "description": "Optional canonical tag names or aliases to filter by (aliases fold transparently; max 5 tags)."
                },
                "cardKind": {
                    "type": "string",
                    "enum": ["atomic", "moc"],
                    "description": "Optional card kind filter (\"atomic\" or \"moc\")."
                },
                "includeArchived": {
                    "type": "boolean",
                    "description": "When true, include cards inside archived folders or soft-deleted tombstones. Defaults to false."
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": KB_MAX_SEARCH_LIMIT,
                    "description": "Maximum number of matching cards to return (1..=50, default 10)."
                },
                "nodeId": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_IDENTIFIER_LEN,
                    "description": "Optional target Primary Knowledge Authority node ID (from polyglot_list_nodes). Omit to query locally."
                }
            }
        }),
    }
}

/// Standard host extension schema for `polyglot_kb_read` (`ADR 0016` Stage 2).
///
/// Origin: ADR 0016 Stage 2 pull-on-demand card inspection.
/// Purpose / invariant: Fetches a single KnowledgeCard by `cardId` with optional graph edges and
/// `SourceAnchor` provenance coordinates without mutating state.
fn kb_read_extension_tool() -> McpToolDefinition {
    McpToolDefinition {
        name: TOOL_KB_READ.to_string(),
        description: "Read a specific KnowledgeCard (atomic card or Auto-MOC) by cardId, optionally including its active typed graph edges and SourceAnchor coordinates for transcript jump portals.".to_string(),
        annotations: McpToolAnnotations::read_only(),
        input_schema: json!({
            "type": "object",
            "required": ["cardId"],
            "additionalProperties": false,
            "properties": {
                "cardId": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_IDENTIFIER_LEN,
                    "description": "Unique identifier of the KnowledgeCard to inspect."
                },
                "includeEdges": {
                    "type": "boolean",
                    "description": "When true (default), include active typed KnowledgeEdges connected to this card."
                },
                "includeAnchors": {
                    "type": "boolean",
                    "description": "When true (default), include full SourceAnchor coordinates (nodeId, sessionId, entryId) attached to this card."
                },
                "nodeId": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_IDENTIFIER_LEN,
                    "description": "Optional target Primary Knowledge Authority node ID (from polyglot_list_nodes). Omit to query locally."
                }
            }
        }),
    }
}

/// Standard host extension schema for `polyglot_kb_link_edge` (`ADR 0016` Stage 2).
///
/// Origin: ADR 0016 Stage 2 reversible typed Knowledge Graph edges (`Anti-False-Supersede`).
/// Purpose / invariant: Creates or soft-deletes typed directional edges (`belongs_to_moc`,
/// `related_to`, `supersedes`, `contradicts`) with optional `scope` isolation so superseded cards
/// are never overwritten or deleted.
fn kb_link_edge_extension_tool() -> McpToolDefinition {
    McpToolDefinition {
        name: TOOL_KB_LINK_EDGE.to_string(),
        description: "Create or reversibly soft-delete a typed directional KnowledgeEdge between two KnowledgeCards (\"belongs_to_moc\", \"related_to\", \"supersedes\", or \"contradicts\"). Never deletes or overwrites target cards; supports scope isolation to prevent false cross-environment supersedence.".to_string(),
        annotations: McpToolAnnotations::idempotent_write(),
        input_schema: json!({
            "type": "object",
            "required": ["fromCardId", "toCardId", "edgeType"],
            "additionalProperties": false,
            "properties": {
                "fromCardId": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_IDENTIFIER_LEN,
                    "description": "Source KnowledgeCard ID for the directed edge."
                },
                "toCardId": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_IDENTIFIER_LEN,
                    "description": "Target KnowledgeCard ID (or Auto-MOC card ID when edgeType=\"belongs_to_moc\")."
                },
                "edgeType": {
                    "type": "string",
                    "enum": ["belongs_to_moc", "related_to", "supersedes", "contradicts"],
                    "description": "Canonical typed relationship kind between fromCardId and toCardId."
                },
                "scope": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_IDENTIFIER_LEN,
                    "description": "Optional environment/context scope binding required to prevent cross-environment false supersedes edges."
                },
                "reason": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_REASON_LEN,
                    "description": "Optional concise rationale recorded in the reversible curation patch log (1..=280 characters)."
                },
                "remove": {
                    "type": "boolean",
                    "description": "When true, soft-deletes (tombstones) the matching edge reversibly instead of creating or restoring it. Defaults to false."
                },
                "nodeId": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_IDENTIFIER_LEN,
                    "description": "Optional target Primary Knowledge Authority node ID (from polyglot_list_nodes). Omit to apply locally."
                }
            }
        }),
    }
}

/// Standard host extension schema for `polyglot_kb_consolidate` (`ADR 0016` Stage 2).
///
/// Origin: ADR 0016 Stage 2 O(1) constant-token two-stage consolidation and Auto-MOC synthesis.
/// Purpose / invariant: Bounds candidate retrieval (`1..=25`), supports dry-run evaluation,
/// optimistic `expectedRev` CAS on apply, and full patch-log rollback via `patchId` on undo.
fn kb_consolidate_extension_tool() -> McpToolDefinition {
    McpToolDefinition {
        name: TOOL_KB_CONSOLIDATE.to_string(),
        description: "Run O(1) two-stage Knowledge Base consolidation and grounded Auto-MOC synthesis (\"dry_run\" previews bounded Top-K proposals without mutating state; \"apply\" commits a GroundingValidator-checked reversible patch guarded by expectedRev CAS; \"undo\" reverts a prior patch by patchId).".to_string(),
        annotations: McpToolAnnotations::idempotent_write(),
        input_schema: json!({
            "type": "object",
            "required": ["mode"],
            "additionalProperties": false,
            "properties": {
                "mode": {
                    "type": "string",
                    "enum": ["dry_run", "apply", "undo"],
                    "description": "Consolidation action: \"dry_run\" evaluates proposals without mutating state; \"apply\" commits a reversible grounded patch; \"undo\" reverts a prior patchId."
                },
                "folderId": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_IDENTIFIER_LEN,
                    "description": "Optional logical topic folder ID restricting Stage A candidate retrieval."
                },
                "candidateCardIds": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": KB_MAX_CONSOLIDATE_CANDIDATES,
                    "items": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": KB_MAX_IDENTIFIER_LEN
                    },
                    "description": "Optional explicit bounded list of candidate KnowledgeCard IDs (1..=25) supplied to Stage B synthesis."
                },
                "expectedRev": {
                    "type": "integer",
                    "minimum": 0,
                    "description": "Optimistic CAS revision guard for mode=\"apply\"; fails cleanly with conflictCode=\"compaction_stale\" if authority rev advanced."
                },
                "patchId": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_IDENTIFIER_LEN,
                    "description": "Target curation patchId to revert when mode=\"undo\"."
                },
                "maxCandidates": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": KB_MAX_CONSOLIDATE_CANDIDATES,
                    "description": "Upper bound on Stage A local retrieval candidates (1..=25, default 8) to preserve O(1) constant-token consolidation."
                },
                "nodeId": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": KB_MAX_IDENTIFIER_LEN,
                    "description": "Optional target Primary Knowledge Authority node ID (from polyglot_list_nodes). Omit to execute locally."
                }
            }
        }),
    }
}

/// Standard host extension schema for `polyglot_external_mcp_search` (`PLG-8`).
///
/// Origin: `PLG-8` two-step on-demand external MCP discovery through the `polyglot-keyring` Data Plane.
/// Purpose / invariant: Lets agents discover bounded external connector tools on demand instead of
/// injecting every external tool schema into the prompt context. Enforces `additionalProperties: false`
/// and intentionally omits caller identity/privilege fields (`sessionId`, `nodeId`, `bypassPermissions`,
/// `approvalToken`, `plane`) so untrusted agent inputs cannot spoof trusted `CallerContext` values.
fn external_mcp_search_extension_tool(cfg: &ExternalMcpBridgeConfig) -> McpToolDefinition {
    let max_limit = cfg.max_search_limit.max(1);
    let default_limit = cfg.default_search_limit.clamp(1, max_limit);
    McpToolDefinition {
        name: TOOL_EXTERNAL_MCP_SEARCH.to_string(),
        description: "Search locally cached external MCP tools managed by the local keyring gateway on demand (step 1 of 2 before calling polyglot_external_mcp_call). Returns compact tool descriptors with connectorId, tool name, inputSchema, and permission annotations without dumping every external catalog into context.".to_string(),
        annotations: McpToolAnnotations::read_only(),
        input_schema: json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "query": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Optional free-text keywords matched against external tool names, descriptions, and connector names."
                },
                "connectorId": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Optional connector identifier restricting tool search to a single configured external MCP connector."
                },
                "readOnlyOnly": {
                    "type": "boolean",
                    "description": "When true, restrict results to external tools explicitly annotated as read-only (automatically forced true inside read-only side branches)."
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": max_limit,
                    "description": format!(
                        "Maximum number of matching external tool descriptors to return (1..={max_limit}, default {default_limit})."
                    )
                }
            }
        }),
    }
}

/// Standard host extension schema for `polyglot_external_mcp_call` (`PLG-8`).
///
/// Origin: `PLG-8` last-hop external MCP invocation through the `polyglot-keyring` Data Plane.
/// Purpose / invariant: Forwards only `(connectorId, toolName, arguments)` while the trusted host
/// bridge populates server-verified `CallerContext` (`nodeId`, `sessionId`, `bypassPermissions`,
/// and any host-issued one-time `approvalToken`). Enforces `additionalProperties: false` so spoofed
/// privilege or plane fields are rejected at schema validation time.
fn external_mcp_call_extension_tool() -> McpToolDefinition {
    McpToolDefinition {
        name: TOOL_EXTERNAL_MCP_CALL.to_string(),
        description: "Invoke a specific external MCP tool discovered via polyglot_external_mcp_search through the local keyring Data Plane gateway (step 2 of 2). Credentials remain isolated inside the local keyring; write tools may trigger host user approval or fail with auth_required/policy_denied according to connector policy.".to_string(),
        annotations: McpToolAnnotations::non_idempotent_write(true),
        input_schema: json!({
            "type": "object",
            "required": ["connectorId", "toolName"],
            "additionalProperties": false,
            "properties": {
                "connectorId": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Target external MCP connector identifier returned by polyglot_external_mcp_search."
                },
                "toolName": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Exact upstream MCP tool name returned by polyglot_external_mcp_search."
                },
                "arguments": {
                    "type": "object",
                    "description": "Optional JSON object of tool arguments matching the tool's inputSchema (defaults to {})."
                }
            }
        }),
    }
}

/// Standard host extension schema for `polyglot_external_mcp_configure` (`PLG-9`).
///
/// Origin: `PLG-9` agent-assisted external MCP connector registration/update routed strictly to a
/// trusted host Control Plane handler (never over `keyring-data.sock`).
/// Purpose / invariant: Declares connector metadata fields only, enforces
/// `additionalProperties: false`, and strictly excludes secret or trusted-context fields
/// (`apiKey`, `bypassPermissions`, `approvalToken`, `nodeId`, `sessionId`, `plane`). Annotated as
/// [`McpToolAnnotations::idempotent_write()`] so read-only side branches fail closed automatically.
pub fn external_mcp_configure_extension_tool() -> McpToolDefinition {
    McpToolDefinition {
        name: TOOL_EXTERNAL_MCP_CONFIGURE.to_string(),
        description: "Register or update non-secret metadata for an external MCP connector via the trusted host Control Plane (endpoint URL, authentication mode, OAuth scopes, or API key header settings). Plaintext secrets/credentials are never accepted by this tool and must be entered directly in the host's native UI; policy applies only to new-connector defaults or explicitly confirmed updates and cannot silently relax read_only to standard.".to_string(),
        annotations: McpToolAnnotations::idempotent_write(),
        input_schema: json!({
            "type": "object",
            "required": ["id", "name", "endpointUrl", "authMode"],
            "additionalProperties": false,
            "properties": {
                "id": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Unique external MCP connector identifier (non-empty, must not contain whitespace)."
                },
                "name": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Human-readable display name for the external MCP connector."
                },
                "endpointUrl": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Remote external MCP server endpoint URL."
                },
                "authMode": {
                    "type": "string",
                    "enum": ["oauth21", "api_key"],
                    "description": "Connector authentication mode (\"oauth21\" or \"api_key\"). Secret material is collected separately by the trusted host UI."
                },
                "policy": {
                    "type": "string",
                    "enum": ["standard", "read_only"],
                    "description": "Optional connector policy (\"standard\" or \"read_only\"). Used only as the default for newly created connectors or for explicitly user-confirmed updates; never silently relaxes \"read_only\" to \"standard\"."
                },
                "oauthScopes": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "minLength": 1
                    },
                    "description": "Optional list of non-empty OAuth 2.1 scope strings requested when authMode is \"oauth21\"."
                },
                "apiKeyHeaderName": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Optional HTTP header name carrying the API key when authMode is \"api_key\" (e.g. \"Authorization\" or \"X-API-Key\")."
                },
                "apiKeyPrefix": {
                    "type": "string",
                    "description": "Optional prefix prepended to the API key header value when authMode is \"api_key\" (e.g. \"Bearer \", or empty string for no prefix)."
                },
                "staticClientId": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Optional static OAuth 2.1 client identifier when the upstream server does not support dynamic client registration."
                }
            }
        }),
    }
}

/// Concise `initialize.instructions` addendum describing the external MCP workflow (`PLG-8`, `PLG-9`).
pub fn external_mcp_additional_instructions() -> String {
    format!(
        "External MCP Connectors (Two-Step On-Demand Flow):\n\
         - External connector catalogs are NOT preloaded into context.\n\
         - Step 1: Call `{search}` with a concise `query` or `connectorId` to discover matching tools and inspect their `inputSchema`.\n\
         - Step 2: Call `{call}` with `connectorId`, `toolName`, and schema-compliant `arguments`. Credentials stay inside the local keyring; non-read-only tools follow host approval and connector policy.\n\
         - Connector Setup: Call `{configure}` to register or update non-secret connector metadata through the trusted host Control Plane (never pass API keys or tokens in tool arguments).",
        search = TOOL_EXTERNAL_MCP_SEARCH,
        call = TOOL_EXTERNAL_MCP_CALL,
        configure = TOOL_EXTERNAL_MCP_CONFIGURE,
    )
}

/// Returns the 3 `PLG-8`/`PLG-9` external MCP gateway host extension tool definitions with explicit config bounds.
pub fn external_mcp_extension_tools_with_config(
    cfg: &ExternalMcpBridgeConfig,
) -> Vec<McpToolDefinition> {
    vec![
        external_mcp_search_extension_tool(cfg),
        external_mcp_call_extension_tool(),
        external_mcp_configure_extension_tool(),
    ]
}

/// Returns the 3 `PLG-8`/`PLG-9` external MCP gateway host extension tool definitions using default bounds.
pub fn external_mcp_extension_tools() -> Vec<McpToolDefinition> {
    external_mcp_extension_tools_with_config(&ExternalMcpBridgeConfig::default())
}

/// Returns the 5 ADR 0016 Stage 1 taxonomy host extension tool definitions in deterministic order.
pub fn taxonomy_extension_tools() -> Vec<McpToolDefinition> {
    vec![
        taxonomy_catalog_extension_tool(),
        taxonomy_list_sessions_extension_tool(),
        taxonomy_file_session_extension_tool(),
        taxonomy_upsert_folder_extension_tool(),
        taxonomy_compact_extension_tool(),
    ]
}

/// Returns the 5 ADR 0016 Stage 2 Knowledge Base host extension tool definitions in deterministic order.
pub fn kb_extension_tools() -> Vec<McpToolDefinition> {
    vec![
        kb_crystallize_extension_tool(),
        kb_search_extension_tool(),
        kb_read_extension_tool(),
        kb_link_edge_extension_tool(),
        kb_consolidate_extension_tool(),
    ]
}

/// Returns all opt-in first-party host extension tool definitions keyed by tool name using
/// configured external MCP bounds (`ADR 0005`, `ADR 0016`, `PLG-8`, `PLG-9`).
pub fn standard_extension_tool_catalog_with_config(
    external_mcp_cfg: &ExternalMcpBridgeConfig,
) -> BTreeMap<String, McpToolDefinition> {
    let mut map = BTreeMap::new();
    let cot = cot_visibility_extension_tool();
    map.insert(cot.name.clone(), cot);
    let ui_mode = ui_mode_extension_tool();
    map.insert(ui_mode.name.clone(), ui_mode);
    for tool in taxonomy_extension_tools() {
        map.insert(tool.name.clone(), tool);
    }
    for tool in kb_extension_tools() {
        map.insert(tool.name.clone(), tool);
    }
    for tool in external_mcp_extension_tools_with_config(external_mcp_cfg) {
        map.insert(tool.name.clone(), tool);
    }
    map
}

/// Returns all opt-in first-party host extension tool definitions keyed by tool name (`ADR 0005`, `ADR 0016`, `PLG-8`, `PLG-9`).
pub fn standard_extension_tool_catalog() -> BTreeMap<String, McpToolDefinition> {
    standard_extension_tool_catalog_with_config(&ExternalMcpBridgeConfig::default())
}
