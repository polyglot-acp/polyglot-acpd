//! Catalog/Detail wire separation, 256 KiB pagination, paginated approval, and
//! entry-asset file stream types (`ADR 0007`, `spec/hub-protocol-v1.schema.json`).
//!
//! These types define the strict network wire contract emitted by `acpd-daemon`
//! and validated by the Hub and remote clients while keeping in-process FFI
//! `TranscriptEntry` / `SessionSnapshotEvent` persistence models untouched.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::acp::{
    AvailableCommand, CompactionStatus, CompactionTrigger, ConfigOption, GoalSnapshot,
    PermissionOption, PlanEntry, StopReason, TokenUsage, ToolCallStatus,
};

use super::{
    is_false, is_zero_u64, AgentActivityState, BackgroundTaskRecord, BranchHandleRecord,
    BranchLandedBy, ChildCompletionStatus, HostTurnMeta, PromptAttachmentSummary,
    ProviderAffinityRecord, SessionHeader, SessionStatus, SessionUsage, SideBranchRecord,
    SideBranchSummaryIndex, SteerPhase, SubagentRecord,
};

/// Structured agent error payload matching `AgentError` in `spec/hub-protocol-v1.schema.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentError {
    /// Human-readable error message from the provider or runtime.
    pub message: String,
    /// `true` when the failure was caused by missing or expired authentication.
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_auth_error: bool,
    /// `true` when the provider subprocess exited unexpectedly.
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_unexpected_exit: bool,
    /// Optional subprocess exit code when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
}

/// Hard wire frame byte ceiling (256 KiB) inclusive of the full UTF-8 outer `Envelope` JSON.
pub const MAX_WIRE_PAGE_BYTES: usize = 262_144;

/// Minimum remaining budget required to pack catalog entries inside `session.snapshot`
/// before falling back to `entries: []` + `hasMoreBefore: true` (`ADR 0007 §4.3`).
pub const SNAPSHOT_MIN_ENTRIES_BUDGET_BYTES: usize = 16_384;

/// Running-entry catalog throttle window in milliseconds (`ADR 0007 §4.6`).
pub const RUNNING_CATALOG_THROTTLE_MS: u64 = 250;

/// Maximum binary payload size (64 MiB) streamed over `node.file.stream.pull`.
pub const MAX_FILE_STREAM_BYTES: u64 = 64 * 1024 * 1024;

/// Closed set of normative error codes defined by ADR 0007 (`CatalogErrorCode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogErrorCode {
    /// Sender violated required fields, types, or strict catalog schema rules.
    InvalidPayload,
    /// Target `entryId`, `traceEntryId`, or `approvalId` does not exist on the owning node.
    EntryNotFound,
    /// Entry exists but has no detail parts or detail was evicted.
    DetailNotAvailable,
    /// Pagination cursor is malformed or out of bounds.
    InvalidCursor,
    /// Requested `entry_asset` or workspace file path does not exist.
    AssetNotFound,
    /// Requested asset exceeds the 64 MiB streaming size cap.
    AssetTooLarge,
    /// Single-frame serialized wire payload exceeded the 256 KiB ceiling.
    PayloadTooLarge,
    /// Target session does not exist on the owning node.
    SessionNotFound,
    /// Owning node is offline or disconnected mid-request.
    NodeOffline,
    /// Caller lacks permission to access the requested node, session, or asset.
    Forbidden,
    /// Envelope message type is unrecognized by the receiver.
    UnsupportedType,
    /// Unexpected server or node runtime failure.
    InternalError,
}

impl CatalogErrorCode {
    /// Returns the canonical snake_case wire error code string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidPayload => "invalid_payload",
            Self::EntryNotFound => "entry_not_found",
            Self::DetailNotAvailable => "detail_not_available",
            Self::InvalidCursor => "invalid_cursor",
            Self::AssetNotFound => "asset_not_found",
            Self::AssetTooLarge => "asset_too_large",
            Self::PayloadTooLarge => "payload_too_large",
            Self::SessionNotFound => "session_not_found",
            Self::NodeOffline => "node_offline",
            Self::Forbidden => "forbidden",
            Self::UnsupportedType => "unsupported_type",
            Self::InternalError => "internal_error",
        }
    }

    /// Returns whether a client may reasonably retry after this error.
    pub const fn is_retryable(self) -> bool {
        matches!(self, Self::NodeOffline | Self::InternalError)
    }
}

/// Closed semantic category of a tool call projected into the catalog (`ToolCallKind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolCallKind {
    /// Tool reads files or metadata without mutating workspace state.
    Read,
    /// Tool edits or writes workspace files.
    Edit,
    /// Tool removes workspace files or resources.
    Delete,
    /// Tool renames or moves workspace files.
    Move,
    /// Tool searches code, files, or external indices.
    Search,
    /// Tool executes shell commands, builds, tests, or MCP calls.
    Execute,
    /// Tool performs internal reasoning or planning.
    Think,
    /// Tool retrieves remote web or network resources.
    Fetch,
    /// Tool switches agent execution mode.
    SwitchMode,
    /// Tool does not match a more specific canonical category.
    Other,
}

impl ToolCallKind {
    /// Normalizes a raw ACP `ToolKind` string into the closed [`ToolCallKind`] enum.
    pub fn from_raw(raw: Option<&str>) -> Self {
        match raw
            .map(str::trim)
            .unwrap_or("")
            .to_ascii_lowercase()
            .as_str()
        {
            "read" => Self::Read,
            "edit" => Self::Edit,
            "delete" => Self::Delete,
            "move" => Self::Move,
            "search" => Self::Search,
            "execute" => Self::Execute,
            "think" => Self::Think,
            "fetch" => Self::Fetch,
            "switch_mode" => Self::SwitchMode,
            _ => Self::Other,
        }
    }
}

/// Closed classification of an on-demand detail payload part (`DetailKind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DetailKind {
    /// Serialized tool arguments (`rawInput`).
    ToolInput,
    /// Serialized tool output or non-image content text (`rawOutput` / text blocks).
    ToolOutput,
    /// Structured file diff (`oldText` / `newText`).
    Diff,
    /// Captured terminal execution stream (`terminalId`, `command`, `output`).
    Terminal,
    /// Reasoning / chain-of-thought text body.
    Thought,
    /// Standard output stream of a local shell entry.
    ShellStdout,
    /// Standard error stream of a local shell entry.
    ShellStderr,
    /// Binary image asset metadata pointer fetched over the HTTP byte channel.
    Image,
}

/// Catalog-level summary of one available on-demand detail category (`DetailPartSummary`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DetailPartSummary {
    /// Node classifies which detail category is available on demand; clients render badges read-only.
    pub kind: DetailKind,
    /// Node reports total UTF-8 bytes (or decoded binary bytes for `Image`); clients render size read-only.
    pub byte_size: u64,
    /// Node reports the number of discrete parts in this category (`>= 1`); clients render counts read-only.
    pub count: u32,
}

/// Catalog-level file mutation summary emitted without diff text (`ToolFileChangeSummary`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolFileChangeSummary {
    /// Node reports the workspace-relative or absolute modified file path; clients render it read-only.
    pub path: String,
    /// Node counts inserted lines in the diff; clients render `+N` read-only.
    pub added_lines: u32,
    /// Node counts removed lines in the diff; clients render `-M` read-only.
    pub removed_lines: u32,
    /// Node flags whether the tool deleted the file; clients render deletion state read-only.
    pub is_deleted: bool,
}

/// Closed set of first-party `polyglot_app` orchestration portal actions (`SessionPortalAction`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionPortalAction {
    /// Portal created a new Polyglot session (`polyglot_create_session`).
    CreateSession,
    /// Portal sent or dispatched a prompt to a session (`polyglot_send_to_session`).
    SendToSession,
    /// Portal read a target session transcript (`polyglot_read_session`).
    ReadSession,
    /// Portal read diffs from a target session (`polyglot_read_session_diffs`).
    ReadSessionDiffs,
    /// Portal fanned out parallel side branches (`polyglot_branch_fanout`).
    BranchFanout,
    /// Portal peeked at mainline and sibling branches (`polyglot_branch_peek`).
    BranchPeek,
    /// Portal returned results from a side branch (`polyglot_branch_return`).
    BranchReturn,
}

/// Closed execution outcome of a projected session portal (`SessionPortalOutcome`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionPortalOutcome {
    /// Portal tool call is still executing or waiting for a reply.
    Pending,
    /// Portal tool call completed successfully.
    Ok,
    /// Cross-session prompt was dispatched asynchronously.
    Dispatched,
    /// Cross-session prompt was queued on a busy target session.
    Queued,
    /// Cross-session dispatch or escalation was denied.
    Denied,
    /// Portal tool call failed with an error.
    Failed,
}

/// Side-branch reference nested inside [`SessionPortalMeta`] (`SessionPortalBranchRef`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionPortalBranchRef {
    /// Node identifies the side branch ID; clients navigate to it read-only.
    pub branch_id: String,
    /// Node optionally attaches the branch's agent profile ID; clients display badges read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_profile_id: Option<String>,
    /// Node optionally attaches the branch display title; clients display it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

/// Strongly-typed navigation metadata projected from first-party `polyglot_app` MCP calls
/// so collapsed portal cards render with zero detail fetches (`SessionPortalMeta`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionPortalMeta {
    /// Node classifies the first-party orchestration action; clients select card layout read-only.
    pub action: SessionPortalAction,
    /// Node summarizes the orchestration outcome; clients render status pills read-only.
    pub outcome: SessionPortalOutcome,
    /// Node projects the target session ID when present; clients navigate to it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_session_id: Option<String>,
    /// Node projects the target node ID when present; clients route navigation read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_node_id: Option<String>,
    /// Node projects the target node display name when present; clients display it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_node_name: Option<String>,
    /// Node projects the target session title when present; clients display it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_title: Option<String>,
    /// Node projects the single branch ID for single-branch actions; clients navigate read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_id: Option<String>,
    /// Node projects the fanned-out branch references when present; clients render chips read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub branches: Vec<SessionPortalBranchRef>,
    /// Node projects the number of changed files returned by `polyglot_read_session_diffs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_count: Option<u32>,
}

/// UTF-8 scalar-boundary byte range descriptor for lossless multi-page text delivery (`TextByteSlice`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TextByteSlice {
    /// Node stamps the starting UTF-8 byte offset within the full string.
    pub offset_bytes: u64,
    /// Node stamps the UTF-8 byte length of this slice.
    pub length_bytes: u64,
    /// Node stamps the total UTF-8 byte length of the full string at snapshot/page time.
    pub total_bytes: u64,
    /// Node sets `true` when this slice covers the final byte (or entire text for complete entries).
    pub is_complete: bool,
}

impl TextByteSlice {
    /// Builds a complete single-slice descriptor for an unsliced UTF-8 string.
    pub fn full(text: &str) -> Self {
        let len = text.len() as u64;
        Self {
            offset_bytes: 0,
            length_bytes: len,
            total_bytes: len,
            is_complete: true,
        }
    }
}

/// Which text half (`old` or `new`) of a diff a [`DiffTextSlice`] describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiffTextSection {
    /// Slice paginates `oldText`.
    Old,
    /// Slice paginates `newText`.
    New,
}

/// UTF-8 scalar-boundary byte range descriptor for paginating large diff payloads (`DiffTextSlice`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffTextSlice {
    /// Node indicates whether `offset_bytes` / `length_bytes` applies to `oldText` or `newText`.
    pub section: DiffTextSection,
    /// Node stamps the starting UTF-8 byte offset within the active diff section.
    pub offset_bytes: u64,
    /// Node stamps the UTF-8 byte length included in this page's slice.
    pub length_bytes: u64,
    /// Node stamps the total UTF-8 byte length of `oldText` (`0` when absent).
    pub total_old_bytes: u64,
    /// Node stamps the total UTF-8 byte length of `newText`.
    pub total_new_bytes: u64,
    /// Node sets `true` when both `oldText` and `newText` have been completely delivered.
    pub is_complete: bool,
}

/// Composite reverse-pagination cursor for `session.snapshot` and `session.entries.page` (`CatalogPageCursor`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogPageCursor {
    /// Exclusive upper entry index boundary when `text_end_byte` is `None`, or target entry index when continuing a sliced prose entry.
    pub entry_seq: u64,
    /// Exclusive UTF-8 byte end offset inside `entry_seq` when a single prose entry spans multiple 256 KiB pages.
    pub text_end_byte: Option<u64>,
}

/// Composite forward-pagination cursor for `session.entry.detail.get` (`DetailPageCursor`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DetailPageCursor {
    /// Zero-based index of the detail part to resume from.
    pub part_index: u32,
    /// Opaque per-part generation token detecting non-prefix replacements in 1 RTT.
    pub part_generation: String,
    /// Next UTF-8 byte offset to read within `part_index`.
    pub byte_offset: u64,
}

/// Target selector for `session.entry.detail.get` and `session.entry.detail.result` (`DetailTarget`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DetailTarget {
    /// Addresses a transcript entry (top-level or nested inside `landedTrace`).
    Entry {
        /// Owning top-level transcript entry ID.
        #[serde(rename = "entryId")]
        entry_id: String,
        /// Nested `ThoughtCatalogEntry` / `ToolCallCatalogEntry` ID inside `landedTrace`, or `null` for top-level entries.
        #[serde(rename = "traceEntryId")]
        trace_entry_id: Option<String>,
    },
    /// Addresses page 2+ of an oversized pending approval.
    Approval {
        /// Active pending approval ID from `approval.requested`.
        #[serde(rename = "approvalId")]
        approval_id: String,
    },
}

/// Identifies a binary asset stored inside a transcript entry on the owning Node (`EntryAssetSource`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntryAssetSource {
    /// Discriminator fixed to `"entry_asset"`.
    pub kind: String,
    /// Owning session ID on the node.
    pub session_id: String,
    /// Owning top-level transcript entry ID.
    pub entry_id: String,
    /// Nested `landedTrace` entry ID when the image lives inside a landed branch trace, else `null`.
    pub trace_entry_id: Option<String>,
    /// Deterministic per-entry asset identifier (e.g. `"img-0"`).
    pub asset_id: String,
}

impl EntryAssetSource {
    /// Constructs a canonical `entry_asset` source descriptor.
    pub fn new(
        session_id: impl Into<String>,
        entry_id: impl Into<String>,
        trace_entry_id: Option<String>,
        asset_id: impl Into<String>,
    ) -> Self {
        Self {
            kind: "entry_asset".to_string(),
            session_id: session_id.into(),
            entry_id: entry_id.into(),
            trace_entry_id,
            asset_id: asset_id.into(),
        }
    }
}

/// Typed source union for `node.file.stream.pull` (`PathAssetSource` | `EntryAssetSource`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NodeFileStreamSource {
    /// Streams a file from the node's local filesystem.
    Path {
        /// Absolute or workspace-relative file path to stream.
        path: String,
        /// Optional workspace root constraining path resolution.
        #[serde(
            rename = "workspacePath",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        workspace_path: Option<String>,
    },
    /// Streams a binary image asset stored inside an active session's transcript entry.
    EntryAsset {
        /// Owning session ID on the node.
        #[serde(rename = "sessionId")]
        session_id: String,
        /// Owning top-level transcript entry ID.
        #[serde(rename = "entryId")]
        entry_id: String,
        /// Nested `landedTrace` entry ID when applicable, else `null`.
        #[serde(rename = "traceEntryId")]
        trace_entry_id: Option<String>,
        /// Deterministic per-entry asset identifier (e.g. `"img-0"`).
        #[serde(rename = "assetId")]
        asset_id: String,
    },
}

/// `node.file.stream.pull` Hub-to-Node reverse pull command (`NodeFileStreamPullRequest`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeFileStreamPullRequest {
    /// Hub mints this single-use stream correlation ID for the HTTP `PUT` upload URL.
    pub stream_id: String,
    /// Hub selects either a workspace disk file (`path`) or transcript asset (`entry_asset`).
    pub source: NodeFileStreamSource,
    /// Client optionally hints a maximum thumbnail pixel width for image streams.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_width: Option<u32>,
    /// Client optionally forwards an HTTP `If-None-Match` ETag for `304 Not Modified` short-circuiting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_none_match: Option<String>,
}

/// Wire encoding discriminator for `tool_input` and `tool_output` detail items.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DetailTextEncoding {
    /// Payload string is canonical UTF-8 JSON text.
    Json,
    /// Payload string is plain UTF-8 text.
    Text,
}

/// Source field discriminator for `DetailPageItem::ToolOutput` (`ADR 0007 §4.5`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolOutputOrigin {
    /// Extracted from `ToolCallEntry.rawOutput`.
    RawOutput,
    /// Extracted from a text/resource block inside `ToolCallEntry.content[]`.
    ContentText,
}

/// Paginated detail item returned inside `session.entry.detail.result` or `approval.requested` (`DetailPageItem`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DetailPageItem {
    /// Paginated JSON or text slice of a tool call's `rawInput`.
    ToolInput {
        /// Zero-based part index within the entry's deterministic part list.
        #[serde(rename = "partIndex")]
        part_index: u32,
        /// Opaque per-part generation token for prefix-stability verification.
        #[serde(rename = "partGeneration")]
        part_generation: String,
        /// `true` when `cursor.partGeneration` mismatched and the node restarted from byte 0.
        replaced: bool,
        /// Encoding format of `data` (`json` or `text`).
        encoding: DetailTextEncoding,
        /// UTF-8 slice of the serialized tool input.
        data: String,
        /// Byte range descriptor for `data`.
        slice: TextByteSlice,
    },
    /// Paginated JSON or text slice of a tool call's `rawOutput` or text content block.
    ToolOutput {
        /// Zero-based part index within the entry's deterministic part list.
        #[serde(rename = "partIndex")]
        part_index: u32,
        /// Opaque per-part generation token for prefix-stability verification.
        #[serde(rename = "partGeneration")]
        part_generation: String,
        /// `true` when `cursor.partGeneration` mismatched and the node restarted from byte 0.
        replaced: bool,
        /// Source field of this output (`raw_output` or `content_text`).
        origin: ToolOutputOrigin,
        /// Encoding format of `data` (`json` or `text`).
        encoding: DetailTextEncoding,
        /// UTF-8 slice of the serialized tool output (exact-match images replaced with `{"$polyglotAssetRef":"<assetId>"}`).
        data: String,
        /// Byte range descriptor for `data`.
        slice: TextByteSlice,
    },
    /// Paginated structured file diff slice.
    Diff {
        /// Zero-based part index within the entry's deterministic part list.
        #[serde(rename = "partIndex")]
        part_index: u32,
        /// Opaque per-part generation token for prefix-stability verification.
        #[serde(rename = "partGeneration")]
        part_generation: String,
        /// `true` when `cursor.partGeneration` mismatched and the node restarted from byte 0.
        replaced: bool,
        /// Modified file path.
        path: String,
        /// `true` when the diff deletes the file.
        #[serde(rename = "isDeleted")]
        is_deleted: bool,
        /// Total added line count for this file diff.
        #[serde(rename = "addedLines")]
        added_lines: u32,
        /// Total removed line count for this file diff.
        #[serde(rename = "removedLines")]
        removed_lines: u32,
        /// Slice of previous file text (or `null` when absent / paginating `newText`).
        #[serde(rename = "oldText")]
        old_text: Option<String>,
        /// Slice of updated file text (empty when paginating `oldText`).
        #[serde(rename = "newText")]
        new_text: String,
        /// Byte range descriptor covering `oldText` and `newText`.
        slice: DiffTextSlice,
    },
    /// Paginated captured terminal output slice.
    Terminal {
        /// Zero-based part index within the entry's deterministic part list.
        #[serde(rename = "partIndex")]
        part_index: u32,
        /// Opaque per-part generation token for prefix-stability verification.
        #[serde(rename = "partGeneration")]
        part_generation: String,
        /// `true` when `cursor.partGeneration` mismatched and the node restarted from byte 0.
        replaced: bool,
        /// Provider terminal stream identifier.
        #[serde(rename = "terminalId")]
        terminal_id: String,
        /// Command executed in the terminal, when known.
        command: Option<String>,
        /// Process exit code once settled, or `null` while running.
        #[serde(rename = "exitCode")]
        exit_code: Option<i32>,
        /// UTF-8 slice of captured terminal output.
        output: String,
        /// Byte range descriptor for `output`.
        slice: TextByteSlice,
    },
    /// Paginated chain-of-thought text slice.
    Thought {
        /// Zero-based part index within the entry's deterministic part list.
        #[serde(rename = "partIndex")]
        part_index: u32,
        /// Opaque per-part generation token for prefix-stability verification.
        #[serde(rename = "partGeneration")]
        part_generation: String,
        /// `true` when `cursor.partGeneration` mismatched and the node restarted from byte 0.
        replaced: bool,
        /// UTF-8 slice of reasoning text.
        text: String,
        /// Byte range descriptor for `text`.
        slice: TextByteSlice,
    },
    /// Paginated stdout slice for a `local_shell` entry.
    ShellStdout {
        /// Zero-based part index within the entry's deterministic part list.
        #[serde(rename = "partIndex")]
        part_index: u32,
        /// Opaque per-part generation token for prefix-stability verification.
        #[serde(rename = "partGeneration")]
        part_generation: String,
        /// `true` when `cursor.partGeneration` mismatched and the node restarted from byte 0.
        replaced: bool,
        /// UTF-8 slice of standard output.
        data: String,
        /// Byte range descriptor for `data`.
        slice: TextByteSlice,
    },
    /// Paginated stderr slice for a `local_shell` entry.
    ShellStderr {
        /// Zero-based part index within the entry's deterministic part list.
        #[serde(rename = "partIndex")]
        part_index: u32,
        /// Opaque per-part generation token for prefix-stability verification.
        #[serde(rename = "partGeneration")]
        part_generation: String,
        /// `true` when `cursor.partGeneration` mismatched and the node restarted from byte 0.
        replaced: bool,
        /// UTF-8 slice of standard error.
        data: String,
        /// Byte range descriptor for `data`.
        slice: TextByteSlice,
    },
    /// Metadata pointer to an image binary asset served via HTTP (`ImageAssetRef`; never carries base64).
    Image {
        /// Zero-based part index within the entry's deterministic part list.
        #[serde(rename = "partIndex")]
        part_index: u32,
        /// Opaque per-part generation token for prefix-stability verification.
        #[serde(rename = "partGeneration")]
        part_generation: String,
        /// `true` when `cursor.partGeneration` mismatched and the node restarted from byte 0.
        replaced: bool,
        /// Deterministic per-entry asset identifier (e.g. `"img-0"`).
        #[serde(rename = "assetId")]
        asset_id: String,
        /// MIME type of the decoded image (e.g. `"image/png"`).
        #[serde(rename = "mimeType")]
        mime_type: String,
        /// Decoded binary byte size of the image.
        #[serde(rename = "byteSize")]
        byte_size: u64,
        /// Optional pixel width when known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        width: Option<u32>,
        /// Optional pixel height when known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        height: Option<u32>,
        /// Optional 64-hex SHA-256 digest of decoded image bytes (also used as HTTP ETag).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sha256: Option<String>,
        /// Typed HTTP `entry_asset` locator for streaming raw bytes.
        source: EntryAssetSource,
    },
}

/// Wire-safe queued prompt record for catalog snapshots and deltas (`CatalogQueuedPromptItem`).
///
/// Strictly uses [`PromptAttachmentSummary`] so queued prompts never carry inline `bytesBase64`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogQueuedPromptItem {
    /// Engine mints this unique queued prompt identifier; clients reference it in `prompt.queue.control`.
    pub id: String,
    /// Client supplied queued prompt text; engine preserves it until dequeued.
    pub text: String,
    /// Wire-safe attachment metadata summaries (never contains `bytesBase64`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<PromptAttachmentSummary>,
    /// Optional workflow mode badge applied when this queued prompt runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_mode_name: Option<String>,
    /// Optional originating sibling session ID for delegated wakeups.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_id: Option<String>,
    /// Optional originating sibling session title for attribution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_title: Option<String>,
    /// Delegation chain guarding against cross-session recursion cycles.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegation_chain: Vec<String>,
    /// Optional temporary per-turn ACP config overrides.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub config_overrides: BTreeMap<String, String>,
    /// Optional ACP config values restored after the overridden turn settles.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub restore_config_after_turn: BTreeMap<String, String>,
    /// Optional display name of the originating device.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_device_name: Option<String>,
    /// Optional UTC RFC 3339 timestamp when enqueued.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    /// Epoch milliseconds when enqueued.
    pub created_at_ms: u64,
    /// Marks whether this queued prompt represents an opted-in child-completion wakeup.
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_child_completion_notification: bool,
    /// Node projects host-maintenance turn metadata preserved on queued prompts (`ADR 0019`); clients render queued indicators read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_meta: Option<HostTurnMeta>,
}

/// Catalog-only frozen trace entry nested inside `AssistantMessageCatalogEntry.landedTrace`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum LandedTraceCatalogEntry {
    /// Frozen chain-of-thought catalog summary (detail fetched via `DetailTarget::Entry { entry_id, trace_entry_id }`).
    Thought {
        /// Unique trace entry ID.
        id: String,
        /// Zero-based sequence index within `landedTrace`.
        seq: u64,
        /// UTC RFC 3339 creation timestamp.
        timestamp: String,
        /// UTC RFC 3339 reasoning start timestamp.
        #[serde(rename = "startedAt")]
        started_at: String,
        /// UTC RFC 3339 reasoning completion timestamp, or `null`.
        #[serde(rename = "completedAt")]
        completed_at: Option<String>,
        /// Reasoning duration in milliseconds, or `null`.
        #[serde(rename = "durationMs")]
        duration_ms: Option<u64>,
        /// Available on-demand detail part summaries.
        details: Vec<DetailPartSummary>,
        /// Opaque restart-safe detail version tag.
        #[serde(rename = "detailTag")]
        detail_tag: String,
        /// Optional provider agent ID.
        #[serde(rename = "agentId", default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        /// Optional provider model ID.
        #[serde(rename = "modelId", default, skip_serializing_if = "Option::is_none")]
        model_id: Option<String>,
        /// Optional provider model display label.
        #[serde(
            rename = "modelLabel",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        model_label: Option<String>,
        /// Optional side-branch ID.
        #[serde(rename = "branchId", default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// Detached flag from mainline resets.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Optional epoch at which this entry was detached.
        #[serde(
            rename = "detachedAtEpoch",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        detached_at_epoch: Option<u64>,
    },
    /// Frozen tool-call catalog summary (detail fetched via `DetailTarget::Entry { entry_id, trace_entry_id }`).
    ToolCall {
        /// Unique trace entry ID.
        id: String,
        /// Zero-based sequence index within `landedTrace`.
        seq: u64,
        /// UTC RFC 3339 creation timestamp.
        timestamp: String,
        /// Provider tool call identifier.
        #[serde(rename = "toolCallId")]
        tool_call_id: String,
        /// Short human-readable tool title.
        title: String,
        /// Closed semantic tool kind.
        kind: ToolCallKind,
        /// Tool execution status.
        status: ToolCallStatus,
        /// Execution duration in milliseconds, or `null`.
        #[serde(rename = "durationMs")]
        duration_ms: Option<u64>,
        /// Catalog-level modified file summaries (without diff text).
        #[serde(rename = "changedFiles")]
        changed_files: Vec<ToolFileChangeSummary>,
        /// Available on-demand detail part summaries.
        details: Vec<DetailPartSummary>,
        /// Opaque restart-safe detail version tag.
        #[serde(rename = "detailTag")]
        detail_tag: String,
        /// Optional provider agent ID.
        #[serde(rename = "agentId", default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        /// Optional canonical tool name projected by the node.
        #[serde(rename = "toolName", default, skip_serializing_if = "Option::is_none")]
        tool_name: Option<String>,
        /// Optional strongly-typed session portal navigation metadata.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        portal: Option<SessionPortalMeta>,
        /// Optional side-branch ID.
        #[serde(rename = "branchId", default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// Detached flag from mainline resets.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Optional epoch at which this entry was detached.
        #[serde(
            rename = "detachedAtEpoch",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        detached_at_epoch: Option<u64>,
    },
}

/// Catalog-only transcript entry transmitted in `session.snapshot`, `session.entries.page.result`,
/// `session.delta`, and `session.branch.peek.result` (`CatalogEntry`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CatalogEntry {
    /// User prompt catalog entry carrying prose (or UTF-8 slice) and wire-safe attachment summaries.
    UserPrompt {
        /// Unique transcript entry ID.
        id: String,
        /// Zero-based entry index within the session transcript.
        seq: u64,
        /// UTC RFC 3339 creation timestamp.
        timestamp: String,
        /// Prompt prose (or bounded UTF-8 slice when the entry exceeds one 256 KiB page).
        text: String,
        /// UTF-8 byte slice descriptor for `text`.
        #[serde(rename = "textSlice")]
        text_slice: TextByteSlice,
        /// Wire-safe attachment metadata summaries (never contains `bytesBase64`).
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        attachments: Vec<PromptAttachmentSummary>,
        /// Optional invoked slash-skill display label.
        #[serde(
            rename = "invokedSkillLabel",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        invoked_skill_label: Option<String>,
        /// Optional provider compatibility notice.
        #[serde(
            rename = "compatNotice",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        compat_notice: Option<String>,
        /// `true` when dispatched as a mid-turn steer prompt.
        #[serde(rename = "isSteered", default, skip_serializing_if = "is_false")]
        is_steered: bool,
        /// Optional originating session ID for cross-session dispatches.
        #[serde(
            rename = "sourceSessionId",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        source_session_id: Option<String>,
        /// Optional originating session title for attribution.
        #[serde(
            rename = "sourceSessionTitle",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        source_session_title: Option<String>,
        /// Optional cross-session delegation hop depth.
        #[serde(
            rename = "delegationDepth",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        delegation_depth: Option<u32>,
        /// Optional side-branch ID.
        #[serde(rename = "branchId", default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// `true` when detached by a mainline reset.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Optional epoch at which this entry was detached.
        #[serde(
            rename = "detachedAtEpoch",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        detached_at_epoch: Option<u64>,
        /// Node projects resolved host-maintenance turn metadata from the engine (`ADR 0019`); clients group and project entries by it read-only.
        #[serde(rename = "turnMeta", default, skip_serializing_if = "Option::is_none")]
        turn_meta: Option<HostTurnMeta>,
    },
    /// Assistant message catalog entry carrying prose (or UTF-8 slice) and catalog-only `landedTrace`.
    AssistantMessage {
        /// Unique transcript entry ID.
        id: String,
        /// Zero-based entry index within the session transcript.
        seq: u64,
        /// UTC RFC 3339 creation timestamp.
        timestamp: String,
        /// Assistant response prose (or bounded UTF-8 slice when oversized).
        text: String,
        /// UTF-8 byte slice descriptor for `text`.
        #[serde(rename = "textSlice")]
        text_slice: TextByteSlice,
        /// `true` while tokens are actively streaming.
        #[serde(rename = "isStreaming")]
        is_streaming: bool,
        /// Optional upstream provider message ID.
        #[serde(rename = "messageId", default, skip_serializing_if = "Option::is_none")]
        message_id: Option<String>,
        /// Optional provider agent ID.
        #[serde(rename = "agentId", default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        /// Optional provider model ID.
        #[serde(rename = "modelId", default, skip_serializing_if = "Option::is_none")]
        model_id: Option<String>,
        /// Optional provider model display label.
        #[serde(
            rename = "modelLabel",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        model_label: Option<String>,
        /// Optional per-turn token usage summary.
        #[serde(rename = "turnUsage", default, skip_serializing_if = "Option::is_none")]
        turn_usage: Option<TokenUsage>,
        /// Optional end-to-end turn duration in milliseconds.
        #[serde(
            rename = "turnDurationMs",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        turn_duration_ms: Option<u64>,
        /// Optional side-branch ID.
        #[serde(rename = "branchId", default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// Optional owning in-session subagent ID (`PLG-24`).
        #[serde(
            rename = "subagentId",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        subagent_id: Option<String>,
        /// `true` when detached by a mainline reset.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Optional epoch at which this entry was detached.
        #[serde(
            rename = "detachedAtEpoch",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        detached_at_epoch: Option<u64>,
        /// Optional side-branch ID summarized by this landed entry.
        #[serde(
            rename = "summaryOfBranchId",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        summary_of_branch_id: Option<String>,
        /// Optional actor that landed the branch.
        #[serde(rename = "landedBy", default, skip_serializing_if = "Option::is_none")]
        landed_by: Option<BranchLandedBy>,
        /// Optional atomic convergence merge group ID.
        #[serde(
            rename = "mergeGroupId",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        merge_group_id: Option<String>,
        /// Catalog-only frozen trace items from a landed side branch.
        #[serde(rename = "landedTrace", default, skip_serializing_if = "Vec::is_empty")]
        landed_trace: Vec<LandedTraceCatalogEntry>,
        /// Node projects resolved host-maintenance turn metadata from the engine (`ADR 0019`); clients group and project entries by it read-only.
        #[serde(rename = "turnMeta", default, skip_serializing_if = "Option::is_none")]
        turn_meta: Option<HostTurnMeta>,
    },
    /// Tool call catalog entry strictly excluding `rawInput`, `rawOutput`, `content`, and diff bodies.
    ToolCall {
        /// Unique transcript entry ID.
        id: String,
        /// Zero-based entry index within the session transcript.
        seq: u64,
        /// UTC RFC 3339 creation timestamp.
        timestamp: String,
        /// Provider tool call identifier.
        #[serde(rename = "toolCallId")]
        tool_call_id: String,
        /// Short human-readable tool title.
        title: String,
        /// Closed semantic tool kind.
        kind: ToolCallKind,
        /// Tool execution status.
        status: ToolCallStatus,
        /// Execution duration in milliseconds, or `null` while running/unknown.
        #[serde(rename = "durationMs")]
        duration_ms: Option<u64>,
        /// Catalog-level modified file summaries (without diff text).
        #[serde(rename = "changedFiles")]
        changed_files: Vec<ToolFileChangeSummary>,
        /// Available on-demand detail part summaries.
        details: Vec<DetailPartSummary>,
        /// Opaque restart-safe detail version tag.
        #[serde(rename = "detailTag")]
        detail_tag: String,
        /// Optional provider agent ID.
        #[serde(rename = "agentId", default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        /// Optional canonical tool name projected by the node.
        #[serde(rename = "toolName", default, skip_serializing_if = "Option::is_none")]
        tool_name: Option<String>,
        /// Optional strongly-typed session portal navigation metadata.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        portal: Option<SessionPortalMeta>,
        /// Optional side-branch ID.
        #[serde(rename = "branchId", default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// Optional owning in-session subagent ID (`PLG-24`, `PLG-25`).
        #[serde(
            rename = "subagentId",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        subagent_id: Option<String>,
        /// `true` when detached by a mainline reset.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Optional epoch at which this entry was detached.
        #[serde(
            rename = "detachedAtEpoch",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        detached_at_epoch: Option<u64>,
        /// Node projects resolved host-maintenance turn metadata from the engine (`ADR 0019`); clients group and project entries by it read-only.
        #[serde(rename = "turnMeta", default, skip_serializing_if = "Option::is_none")]
        turn_meta: Option<HostTurnMeta>,
    },
    /// Chain-of-thought catalog entry strictly excluding raw reasoning text.
    Thought {
        /// Unique transcript entry ID.
        id: String,
        /// Zero-based entry index within the session transcript.
        seq: u64,
        /// UTC RFC 3339 creation timestamp.
        timestamp: String,
        /// UTC RFC 3339 reasoning start timestamp.
        #[serde(rename = "startedAt")]
        started_at: String,
        /// UTC RFC 3339 reasoning completion timestamp, or `null` while active.
        #[serde(rename = "completedAt")]
        completed_at: Option<String>,
        /// Reasoning duration in milliseconds, or `null` while active.
        #[serde(rename = "durationMs")]
        duration_ms: Option<u64>,
        /// Available on-demand detail part summaries.
        details: Vec<DetailPartSummary>,
        /// Opaque restart-safe detail version tag.
        #[serde(rename = "detailTag")]
        detail_tag: String,
        /// Optional provider agent ID.
        #[serde(rename = "agentId", default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        /// Optional provider model ID.
        #[serde(rename = "modelId", default, skip_serializing_if = "Option::is_none")]
        model_id: Option<String>,
        /// Optional provider model display label.
        #[serde(
            rename = "modelLabel",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        model_label: Option<String>,
        /// Optional side-branch ID.
        #[serde(rename = "branchId", default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// Optional owning in-session subagent ID (`PLG-24`).
        #[serde(
            rename = "subagentId",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        subagent_id: Option<String>,
        /// `true` when detached by a mainline reset.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Optional epoch at which this entry was detached.
        #[serde(
            rename = "detachedAtEpoch",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        detached_at_epoch: Option<u64>,
        /// Node projects resolved host-maintenance turn metadata from the engine (`ADR 0019`); clients group and project entries by it read-only.
        #[serde(rename = "turnMeta", default, skip_serializing_if = "Option::is_none")]
        turn_meta: Option<HostTurnMeta>,
    },
    /// Local shell catalog entry strictly excluding `stdout` and `stderr` streams.
    LocalShell {
        /// Unique transcript entry ID.
        id: String,
        /// Zero-based entry index within the session transcript.
        seq: u64,
        /// UTC RFC 3339 creation timestamp.
        timestamp: String,
        /// Shell command string executed by the host.
        command: String,
        /// Working directory where the command ran.
        #[serde(rename = "workingDirectory")]
        working_directory: String,
        /// Process exit code once settled, or `null` while running.
        #[serde(rename = "exitCode")]
        exit_code: Option<i32>,
        /// `true` while the shell command is running.
        #[serde(rename = "isRunning")]
        is_running: bool,
        /// Execution duration in milliseconds, or `null` while running.
        #[serde(rename = "durationMs")]
        duration_ms: Option<u64>,
        /// `true` when command output was shared into agent context.
        #[serde(rename = "sharedWithAgent")]
        shared_with_agent: bool,
        /// `true` when shared output has already been delivered to the agent.
        #[serde(rename = "contextDelivered")]
        context_delivered: bool,
        /// Available on-demand detail part summaries (`shell_stdout`, `shell_stderr`).
        details: Vec<DetailPartSummary>,
        /// Opaque restart-safe detail version tag.
        #[serde(rename = "detailTag")]
        detail_tag: String,
        /// Optional side-branch ID.
        #[serde(rename = "branchId", default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// `true` when detached by a mainline reset.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Optional epoch at which this entry was detached.
        #[serde(
            rename = "detachedAtEpoch",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        detached_at_epoch: Option<u64>,
    },
    /// Provider handoff divider catalog entry.
    ProviderHandoff {
        /// Unique transcript entry ID.
        id: String,
        /// Zero-based entry index within the session transcript.
        seq: u64,
        /// UTC RFC 3339 creation timestamp.
        timestamp: String,
        /// Previous provider agent ID.
        #[serde(rename = "fromAgentId")]
        from_agent_id: String,
        /// Target provider agent ID.
        #[serde(rename = "toAgentId")]
        to_agent_id: String,
        /// Target provider display name.
        #[serde(rename = "toAgentName")]
        to_agent_name: String,
        /// Optional target model display label.
        #[serde(
            rename = "toModelLabel",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        to_model_label: Option<String>,
        /// Optional short handoff summary note.
        #[serde(
            rename = "summaryNote",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        summary_note: Option<String>,
        /// Optional side-branch ID.
        #[serde(rename = "branchId", default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// `true` when detached by a mainline reset.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Optional epoch at which this entry was detached.
        #[serde(
            rename = "detachedAtEpoch",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        detached_at_epoch: Option<u64>,
    },
    /// Context compaction catalog entry carrying optional paginated `summary` + `summarySlice`.
    Compaction {
        /// Unique transcript entry ID.
        id: String,
        /// Zero-based entry index within the session transcript.
        seq: u64,
        /// UTC RFC 3339 creation timestamp.
        timestamp: String,
        /// Compaction lifecycle status.
        status: CompactionStatus,
        /// Compaction trigger classification.
        #[serde(default)]
        trigger: CompactionTrigger,
        /// Optional compaction summary prose (or bounded UTF-8 slice).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        /// Optional UTF-8 byte slice descriptor for `summary`.
        #[serde(
            rename = "summarySlice",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        summary_slice: Option<TextByteSlice>,
        /// Optional pre-compaction context token count.
        #[serde(
            rename = "tokensBefore",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        tokens_before: Option<u64>,
        /// Optional post-compaction context token count.
        #[serde(
            rename = "tokensAfter",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        tokens_after: Option<u64>,
        /// Optional compaction failure diagnostic.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        /// Optional side-branch ID.
        #[serde(rename = "branchId", default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// `true` when detached by a mainline reset.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Optional epoch at which this entry was detached.
        #[serde(
            rename = "detachedAtEpoch",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        detached_at_epoch: Option<u64>,
    },
    /// Asynchronous child-session completion catalog entry.
    ChildCompletion {
        /// Unique transcript entry ID.
        id: String,
        /// Zero-based entry index within the session transcript.
        seq: u64,
        /// UTC RFC 3339 creation timestamp.
        timestamp: String,
        /// Completed child session ID.
        #[serde(rename = "childSessionId")]
        child_session_id: String,
        /// Optional child session display title.
        #[serde(
            rename = "childTitle",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        child_title: Option<String>,
        /// Originating node ID where the child executed.
        #[serde(rename = "sourceNodeId")]
        source_node_id: String,
        /// Terminal child execution outcome.
        status: ChildCompletionStatus,
        /// Optional child completion summary (or bounded UTF-8 slice).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        /// Optional UTF-8 byte slice descriptor for `summary`.
        #[serde(
            rename = "summarySlice",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        summary_slice: Option<TextByteSlice>,
        /// Optional failure diagnostic.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        /// Optional side-branch ID.
        #[serde(rename = "branchId", default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// `true` when detached by a mainline reset.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Optional epoch at which this entry was detached.
        #[serde(
            rename = "detachedAtEpoch",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        detached_at_epoch: Option<u64>,
    },
}

impl CatalogEntry {
    /// Returns the stable transcript entry ID of this catalog item.
    pub fn id(&self) -> &str {
        match self {
            Self::UserPrompt { id, .. }
            | Self::AssistantMessage { id, .. }
            | Self::ToolCall { id, .. }
            | Self::Thought { id, .. }
            | Self::LocalShell { id, .. }
            | Self::ProviderHandoff { id, .. }
            | Self::Compaction { id, .. }
            | Self::ChildCompletion { id, .. } => id,
        }
    }

    /// Returns the zero-based transcript sequence index of this catalog item.
    pub fn seq(&self) -> u64 {
        match self {
            Self::UserPrompt { seq, .. }
            | Self::AssistantMessage { seq, .. }
            | Self::ToolCall { seq, .. }
            | Self::Thought { seq, .. }
            | Self::LocalShell { seq, .. }
            | Self::ProviderHandoff { seq, .. }
            | Self::Compaction { seq, .. }
            | Self::ChildCompletion { seq, .. } => *seq,
        }
    }
}

/// Catalog-only wire `session.snapshot` payload (`SessionSnapshot`, `<= 256 KiB` outer envelope).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogSessionSnapshot {
    /// Authoritative session header at `seq`.
    pub header: SessionHeader,
    /// Latest monotonic delta sequence number reflected in this snapshot.
    pub seq: u64,
    /// Optional active upstream ACP session ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acp_session_id: Option<String>,
    /// Optional per-provider native ACP session affinities.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub provider_sessions: BTreeMap<String, ProviderAffinityRecord>,
    /// Current mainline reset epoch.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub mainline_epoch: u64,
    /// Metadata records for side branches.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub side_branches: Vec<SideBranchRecord>,
    /// Epoch-scoped side-branch ACP handles.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub branch_handles: Vec<BranchHandleRecord>,
    /// Newest catalog entries fitting within the 256 KiB frame ceiling (ordered ascending by `seq`).
    pub entries: Vec<CatalogEntry>,
    /// Total number of transcript entries in the session at `seq`.
    pub total_entry_count: u64,
    /// `true` when older catalog entries (or earlier UTF-8 slices) remain before `entries[0]`.
    pub has_more_before: bool,
    /// Reverse cursor to pass to `session.entries.page`, or `null` when `has_more_before` is `false`.
    pub next_before_cursor: Option<CatalogPageCursor>,
    /// IDs of active pending approvals (each emitted as its own `<= 256 KiB` `approval.requested` frame).
    pub pending_approval_ids: Vec<String>,
    /// Whether permission bypass mode is active.
    #[serde(default, skip_serializing_if = "is_false")]
    pub bypass_permissions: bool,
    /// Live ACP config options for this session.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub config_options: Vec<ConfigOption>,
    /// Available slash commands for this session.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_commands: Vec<AvailableCommand>,
    /// Current agent plan entries.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub plan: Vec<PlanEntry>,
    /// Active autonomous session goal when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_goal: Option<GoalSnapshot>,
    /// Current context window and throughput telemetry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<SessionUsage>,
    /// Stop reason from the most recent turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_stop_reason: Option<StopReason>,
    /// Structured error when the session is in error state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<AgentError>,
    /// Optional recovery notice displayed to the user.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery_notice: Option<String>,
    /// Paths of files deleted during the session.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deleted_file_paths: Vec<String>,
    /// Wire-safe FIFO queued prompts (no inline `bytesBase64`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queued_prompts: Vec<CatalogQueuedPromptItem>,
    /// Whether FIFO queue draining is paused.
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_queue_paused: bool,
    /// Optional reason why FIFO queue draining is paused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_pause_reason: Option<String>,
    /// Active mid-turn steering lifecycle phase.
    #[serde(default, skip_serializing_if = "SteerPhase::is_idle")]
    pub steer_phase: SteerPhase,
    /// Wire-safe buffered mid-turn steer prompts (no inline `bytesBase64`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steer_buffer: Vec<CatalogQueuedPromptItem>,
    /// Detached background tasks tracked outside foreground turns.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub background_tasks: Vec<BackgroundTaskRecord>,
    /// Tracked in-session subagent records (`PLG-24`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subagents: Vec<SubagentRecord>,
    /// Aggregated file-change summaries across the session (without diff text).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub touched_files: Vec<ToolFileChangeSummary>,
}

/// `session.entries.page` reverse catalog pagination request (`SessionEntriesPageRequest`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionEntriesPageRequest {
    /// Owning node ID routed by the Hub.
    pub node_id: String,
    /// Target session ID.
    pub session_id: String,
    /// Composite reverse cursor returned by the previous snapshot or page, or `null` for tail page.
    pub before_cursor: Option<CatalogPageCursor>,
    /// Optional upper bound on returned entries per page (1..=200, default 80).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_entries: Option<u32>,
}

/// `session.entries.page.result` reverse catalog pagination response (`SessionEntriesPageResult`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionEntriesPageResult {
    /// Echoed session ID.
    pub session_id: String,
    /// Older catalog entries ordered ascending by `seq` within the 256 KiB outer envelope ceiling.
    pub entries: Vec<CatalogEntry>,
    /// Total number of transcript entries in the session at read time.
    pub total_entry_count: u64,
    /// `true` when additional older entries or earlier UTF-8 slices remain.
    pub has_more_before: bool,
    /// Next reverse cursor to request, or `null` when the beginning of the session is reached.
    pub next_before_cursor: Option<CatalogPageCursor>,
}

/// `session.entry.detail.get` on-demand detail pull request (`SessionEntryDetailGetRequest`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionEntryDetailGetRequest {
    /// Owning node ID routed by the Hub.
    pub node_id: String,
    /// Target session ID.
    pub session_id: String,
    /// Selects a transcript entry (top-level or `landedTrace`) or an active pending approval.
    pub target: DetailTarget,
    /// Optional subset of [`DetailKind`] categories to fetch (`null` fetches all parts).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kinds: Option<Vec<DetailKind>>,
    /// Forward pagination cursor (`null` starts from part 0, byte 0).
    pub cursor: Option<DetailPageCursor>,
    /// Optional cached `detailTag`; if unchanged and `cursor` is `null`, node returns `notModified: true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_none_match_tag: Option<String>,
}

/// `session.entry.detail.result` paginated detail response (`SessionEntryDetailResult`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionEntryDetailResult {
    /// Echoed session ID.
    pub session_id: String,
    /// Echoed entry or approval target selector.
    pub target: DetailTarget,
    /// Current opaque restart-safe `detailTag` at read time.
    pub detail_tag: String,
    /// `true` when `ifNoneMatchTag` matched and `items` is intentionally empty.
    pub not_modified: bool,
    /// `true` when the part list restructured and the node restarted pagination at `(partIndex: 0, byteOffset: 0)`.
    pub reset_to_start: bool,
    /// Paginated detail items fitting within the 256 KiB outer envelope ceiling.
    pub items: Vec<DetailPageItem>,
    /// `true` when more detail pages remain after `items`.
    pub has_more: bool,
    /// Forward cursor for the next page, or `null` when `has_more` is `false`.
    pub next_cursor: Option<DetailPageCursor>,
}

/// Catalog-only incremental `session.delta` batch (`SessionDelta`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogSessionDelta {
    /// Target session ID.
    pub session_id: String,
    /// Strictly increasing per-session delta sequence number (`>= 1`).
    pub seq: u64,
    /// Coalescing window in milliseconds (default 16).
    #[serde(default = "default_coalesce_window_ms")]
    pub coalesce_window_ms: u32,
    /// Non-empty ordered catalog delta operations.
    pub ops: Vec<CatalogDeltaOp>,
}

fn default_coalesce_window_ms() -> u32 {
    crate::DEFAULT_DELTA_COALESCE_WINDOW_MS
}

/// Single catalog-only incremental delta operation (`CatalogDeltaOp`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum CatalogDeltaOp {
    /// Appends a new catalog entry to the session transcript.
    EntryAppend {
        /// New catalog entry (never carries tool/thought/shell detail bodies).
        entry: CatalogEntry,
    },
    /// Replaces an existing catalog entry by `entryId`.
    EntryUpdate {
        /// Identifier of the entry being replaced.
        #[serde(rename = "entryId")]
        entry_id: String,
        /// Updated catalog entry.
        entry: CatalogEntry,
    },
    /// Appends streaming prose (`field == "text"` only) to a `user_prompt` or `assistant_message`.
    TextAppend {
        /// Target prose entry ID.
        #[serde(rename = "entryId")]
        entry_id: String,
        /// Field name, strictly `"text"` on the catalog wire.
        field: String,
        /// UTF-8 text chunk to append.
        delta: String,
        /// Optional streaming state flag.
        #[serde(
            rename = "isStreaming",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        is_streaming: Option<bool>,
    },
    /// Marks a streaming entry finalized with optional completion metadata.
    EntryFinalize {
        /// Finalized entry ID.
        #[serde(rename = "entryId")]
        entry_id: String,
        /// Optional UTC RFC 3339 completion timestamp.
        #[serde(
            rename = "completedAt",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        completed_at: Option<String>,
        /// Optional streaming state flag (`false` once settled).
        #[serde(
            rename = "isStreaming",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        is_streaming: Option<bool>,
        /// Optional process exit code.
        #[serde(rename = "exitCode", default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        /// Optional duration in milliseconds.
        #[serde(
            rename = "durationMs",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        duration_ms: Option<u64>,
        /// Optional per-turn token usage summary.
        #[serde(rename = "turnUsage", default, skip_serializing_if = "Option::is_none")]
        turn_usage: Option<TokenUsage>,
        /// Optional end-to-end turn duration in milliseconds.
        #[serde(
            rename = "turnDurationMs",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        turn_duration_ms: Option<u64>,
    },
    /// Catalog-only patch for a `tool_call` entry (never carries `content`, `rawInput`, or `rawOutput`).
    ToolCallPatch {
        /// Target transcript entry ID.
        #[serde(rename = "entryId")]
        entry_id: String,
        /// Provider tool call ID.
        #[serde(rename = "toolCallId")]
        tool_call_id: String,
        /// Optional updated title.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        /// Optional updated closed tool kind.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<ToolCallKind>,
        /// Optional updated execution status.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<ToolCallStatus>,
        /// Optional execution duration in milliseconds.
        #[serde(
            rename = "durationMs",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        duration_ms: Option<u64>,
        /// Optional updated file-change summaries (no diff bodies).
        #[serde(
            rename = "changedFiles",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        changed_files: Option<Vec<ToolFileChangeSummary>>,
        /// Optional updated available detail part summaries.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<Vec<DetailPartSummary>>,
        /// Current opaque restart-safe `detailTag`.
        #[serde(rename = "detailTag")]
        detail_tag: String,
        /// Optional projected canonical tool name.
        #[serde(rename = "toolName", default, skip_serializing_if = "Option::is_none")]
        tool_name: Option<String>,
        /// Optional projected session portal metadata.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        portal: Option<SessionPortalMeta>,
    },
    /// Catalog-only patch for a `thought` entry (never carries raw thought text).
    ThoughtPatch {
        /// Target thought entry ID.
        #[serde(rename = "entryId")]
        entry_id: String,
        /// Optional UTC RFC 3339 completion timestamp.
        #[serde(
            rename = "completedAt",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        completed_at: Option<String>,
        /// Optional reasoning duration in milliseconds.
        #[serde(
            rename = "durationMs",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        duration_ms: Option<u64>,
        /// Updated available detail part summaries.
        details: Vec<DetailPartSummary>,
        /// Current opaque restart-safe `detailTag`.
        #[serde(rename = "detailTag")]
        detail_tag: String,
    },
    /// Catalog-only patch for a `local_shell` entry (never carries `stdout` or `stderr`).
    LocalShellPatch {
        /// Target local shell entry ID.
        #[serde(rename = "entryId")]
        entry_id: String,
        /// Optional process exit code once settled.
        #[serde(rename = "exitCode", default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        /// Optional running state flag.
        #[serde(rename = "isRunning", default, skip_serializing_if = "Option::is_none")]
        is_running: Option<bool>,
        /// Optional elapsed duration in milliseconds.
        #[serde(
            rename = "durationMs",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        duration_ms: Option<u64>,
        /// Updated available detail part summaries.
        details: Vec<DetailPartSummary>,
        /// Current opaque restart-safe `detailTag`.
        #[serde(rename = "detailTag")]
        detail_tag: String,
    },
    /// Replaces the current session plan entries.
    PlanReplace {
        /// Updated plan entries.
        entries: Vec<PlanEntry>,
    },
    /// Updates or clears the active autonomous session goal.
    GoalUpdate {
        /// Updated goal snapshot, or `null` when cleared.
        goal: Option<GoalSnapshot>,
    },
    /// Replaces the session context-window and throughput telemetry.
    UsageUpdate {
        /// Updated session usage telemetry.
        usage: SessionUsage,
    },
    /// Replaces live ACP config options.
    ConfigOptionsReplace {
        /// Updated config options.
        #[serde(rename = "configOptions")]
        config_options: Vec<ConfigOption>,
    },
    /// Replaces available slash commands.
    CommandsReplace {
        /// Updated slash commands.
        commands: Vec<AvailableCommand>,
    },
    /// Authoritative session lifecycle status update and foreground settlement barrier.
    StatusUpdate {
        /// Updated session status.
        status: SessionStatus,
        /// Updated fine-grained activity indicator.
        #[serde(rename = "activityState")]
        activity_state: AgentActivityState,
        /// Optional status detail message.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
        /// Optional stop reason when settling a turn.
        #[serde(
            rename = "lastStopReason",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        last_stop_reason: Option<StopReason>,
        /// Optional structured error payload.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<AgentError>,
        /// Optional recovery notice.
        #[serde(
            rename = "recoveryNotice",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        recovery_notice: Option<String>,
    },
    /// Canonical full FIFO prompt queue replacement using wire-safe [`CatalogQueuedPromptItem`].
    QueueReplace {
        /// Current queued prompts without inline `bytesBase64`.
        #[serde(rename = "queuedPrompts")]
        queued_prompts: Vec<CatalogQueuedPromptItem>,
        /// Whether FIFO draining is paused.
        #[serde(rename = "isPaused")]
        is_paused: bool,
        /// Optional pause reason.
        #[serde(
            rename = "pauseReason",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        pause_reason: Option<String>,
    },
    /// Updates session-level metadata fields.
    SessionMetaUpdate {
        /// Optional updated title.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        /// Optional updated RFC 3339 timestamp.
        #[serde(rename = "updatedAt", default, skip_serializing_if = "Option::is_none")]
        updated_at: Option<String>,
        /// Optional updated provider tier badge.
        #[serde(
            rename = "activeTierLabel",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        active_tier_label: Option<String>,
        /// Optional updated agent ID.
        #[serde(rename = "agentId", default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        /// Optional updated bypassPermissions state.
        #[serde(
            rename = "bypassPermissions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        bypass_permissions: Option<bool>,
    },
    /// Updates mid-turn steering lifecycle state using wire-safe [`CatalogQueuedPromptItem`].
    SteerStateUpdate {
        /// Active steer phase.
        phase: SteerPhase,
        /// Buffered steer prompts without inline `bytesBase64`.
        #[serde(
            rename = "bufferedPrompts",
            default,
            skip_serializing_if = "Vec::is_empty"
        )]
        buffered_prompts: Vec<CatalogQueuedPromptItem>,
    },
    /// Replaces detached background tasks tracked outside foreground turns.
    BackgroundTasksReplace {
        /// Updated background task records.
        tasks: Vec<BackgroundTaskRecord>,
    },
    /// Replaces tracked in-session subagent records (`PLG-24`).
    SubagentsReplace {
        /// Updated in-session subagent metadata records.
        subagents: Vec<SubagentRecord>,
    },
    /// Records a mainline reset epoch transition.
    MainlineReset {
        /// Anchor entry ID preserved on mainline.
        #[serde(rename = "anchorEntryId")]
        anchor_entry_id: String,
        /// Epoch immediately before the reset.
        #[serde(rename = "previousEpoch")]
        previous_epoch: u64,
        /// New mainline epoch after the reset.
        #[serde(rename = "mainlineEpoch")]
        mainline_epoch: u64,
        /// IDs of entries detached by the reset.
        #[serde(rename = "detachedEntryIds")]
        detached_entry_ids: Vec<String>,
        /// IDs of branches detached by the reset.
        #[serde(rename = "detachedBranchIds")]
        detached_branch_ids: Vec<String>,
        /// Optional IDs of branches unlanded by the reset.
        #[serde(
            rename = "unlandedBranchIds",
            default,
            skip_serializing_if = "Vec::is_empty"
        )]
        unlanded_branch_ids: Vec<String>,
    },
    /// Records undoing the most recent mainline reset.
    MainlineUndoReset {
        /// Epoch whose detached items were restored.
        #[serde(rename = "restoredEpoch")]
        restored_epoch: u64,
        /// Resulting mainline epoch after undo.
        #[serde(rename = "mainlineEpoch")]
        mainline_epoch: u64,
        /// IDs of entries restored to mainline.
        #[serde(rename = "restoredEntryIds")]
        restored_entry_ids: Vec<String>,
        /// IDs of branches restored.
        #[serde(rename = "restoredBranchIds")]
        restored_branch_ids: Vec<String>,
    },
    /// Replaces all side-branch metadata records.
    SideBranchesReplace {
        /// Updated side-branch metadata records.
        #[serde(rename = "sideBranches")]
        side_branches: Vec<SideBranchRecord>,
    },
    /// Replaces all epoch-scoped side-branch ACP handles.
    BranchHandlesReplace {
        /// Updated branch handle records.
        #[serde(rename = "branchHandles")]
        branch_handles: Vec<BranchHandleRecord>,
    },
}

/// Catalog-only `session.branch.peek.result` payload (`SessionBranchPeekResult`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogSessionBranchPeekResult {
    /// Target session ID.
    pub session_id: String,
    /// Current mainline reset epoch.
    pub mainline_epoch: u64,
    /// Catalog-only mainline delta entries after the branch anchor.
    pub mainline_delta: Vec<CatalogEntry>,
    /// Compact sibling branch summaries.
    pub sibling_summaries: Vec<SideBranchSummaryIndex>,
    /// Optional catalog-only peer branch entries when peeking a specific sibling branch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_entries: Option<Vec<CatalogEntry>>,
}

/// Closed interactive question presentation mode (`PendingQuestionPayload.mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PendingQuestionMode {
    /// Free-form follow-up prompt.
    FollowUpPrompt,
    /// Structured form elicitation (`elicitation/create` `mode: "form"` or `_x.ai/ask_user_question`).
    ElicitationForm,
    /// External URL handoff elicitation (`elicitation/create` `mode: "url"`).
    ElicitationUrl,
}

/// One selectable answer choice inside [`UserQuestionItem`] (`UserQuestionOption`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserQuestionOption {
    /// Machine value returned in `ApprovalOutcome::ElicitationAccept.content`.
    pub value: String,
    /// Human-readable option label.
    pub label: String,
    /// Optional explanatory description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Optional recommended indicator.
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_recommended: bool,
}

/// One interactive question item inside [`PendingQuestionPayload`] (`UserQuestionItem`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserQuestionItem {
    /// Stable answer map key echoed in `ApprovalOutcome::ElicitationAccept.content`.
    pub id: String,
    /// Primary question prompt text shown to the user.
    pub question: String,
    /// Optional short section header or hint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub header: Option<String>,
    /// Selectable choices when the question provides options.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<UserQuestionOption>,
    /// Whether multiple options may be chosen simultaneously.
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_multi_select: bool,
    /// Whether the user may type a custom answer outside `options`.
    #[serde(default = "super::default_true")]
    pub allow_other: bool,
    /// Optional placeholder for custom text entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_placeholder: Option<String>,
    /// Marks secret/password input fields.
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_secret: bool,
    /// Marks boolean yes/no toggle fields.
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_boolean: bool,
    /// Marks integer/number input fields.
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_numeric: bool,
    /// Optional companion schema property key holding free-text notes (`_meta.codex.role == "user_note"`
    /// or `__other` / `_other` / `_note` companion properties) echoed back in `ElicitationAccept.content`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note_field_id: Option<String>,
    /// Optional synthetic option sentinel (e.g. `"None of the above"`) folded into the inline "Other" input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub other_sentinel_value: Option<String>,
}

/// Canonical interactive question payload aligned across ACP `elicitation/create`,
/// Grok `_x.ai/ask_user_question`, and `spec/hub-protocol-v1.schema.json` (`PendingQuestionPayload`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingQuestionPayload {
    /// Stable question group identifier (from `elicitationId`, `toolCallId`, or `approvalId`).
    pub id: String,
    /// Presentation mode (`follow_up_prompt`, `elicitation_form`, or `elicitation_url`).
    pub mode: PendingQuestionMode,
    /// Optional top-level explanatory prompt message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Optional external URL when `mode == PendingQuestionMode::ElicitationUrl`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// Ordered list of interactive questions for the user to answer.
    pub questions: Vec<UserQuestionItem>,
}

impl PendingQuestionPayload {
    /// Converts a raw ACP [`crate::acp::ElicitationRequest`] (including normalized Grok
    /// `_x.ai/ask_user_question` requests) into the canonical [`PendingQuestionPayload`].
    pub fn from_elicitation(req: &crate::acp::ElicitationRequest, fallback_id: &str) -> Self {
        let id = req
            .elicitation_id
            .as_deref()
            .or(req.tool_call_id.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(fallback_id)
            .to_string();

        let mode = match req.mode.trim().to_ascii_lowercase().as_str() {
            "url" | "elicitation_url" => PendingQuestionMode::ElicitationUrl,
            "follow_up_prompt" => PendingQuestionMode::FollowUpPrompt,
            _ => PendingQuestionMode::ElicitationForm,
        };

        let message = Some(req.message.trim().to_string()).filter(|s| !s.is_empty());
        let url = req
            .url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let mut questions = Vec::new();
        if let Some(props) = req
            .requested_schema
            .as_ref()
            .and_then(|s| s.get("properties"))
            .and_then(Value::as_object)
        {
            // Pass 1: Identify companion free-text note/other properties so they fold into their
            // parent question without losing key ownership in `ElicitationAccept.content`:
            // - Codex: `_meta.codex.role == "user_note"` with `_meta.codex.questionId`
            // - Suffix convention: `<parentId>__other`, `<parentId>_other`, `<parentId>_note`
            let mut note_field_by_parent: BTreeMap<String, String> = BTreeMap::new();
            let mut note_field_ids: std::collections::HashSet<String> =
                std::collections::HashSet::new();

            for (key, prop_val) in props {
                let Some(prop) = prop_val.as_object() else {
                    continue;
                };
                if let Some(codex) = prop
                    .get("_meta")
                    .and_then(Value::as_object)
                    .and_then(|m| m.get("codex"))
                    .and_then(Value::as_object)
                {
                    if codex.get("role").and_then(Value::as_str) == Some("user_note") {
                        if let Some(parent_id) = codex
                            .get("questionId")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty() && props.contains_key(*s))
                        {
                            note_field_by_parent.insert(parent_id.to_string(), key.clone());
                            note_field_ids.insert(key.clone());
                            continue;
                        }
                    }
                }
                for suffix in ["__other", "_other", "_note"] {
                    if let Some(parent_id) = key.strip_suffix(suffix) {
                        if !parent_id.is_empty() && props.contains_key(parent_id) {
                            note_field_by_parent.insert(parent_id.to_string(), key.clone());
                            note_field_ids.insert(key.clone());
                            break;
                        }
                    }
                }
            }

            // Pass 2: Project primary question items with preserved companion bindings.
            for (key, prop_val) in props {
                if note_field_ids.contains(key) {
                    continue;
                }
                let Some(prop) = prop_val.as_object() else {
                    continue;
                };
                let prop_type = prop
                    .get("type")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .unwrap_or("string")
                    .to_ascii_lowercase();
                let title = prop
                    .get("title")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(key.as_str())
                    .to_string();
                let header = prop
                    .get("description")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let codex_meta = prop
                    .get("_meta")
                    .and_then(Value::as_object)
                    .and_then(|m| m.get("codex"))
                    .and_then(Value::as_object);
                let is_secret = prop
                    .get("format")
                    .and_then(Value::as_str)
                    .is_some_and(|f| f.eq_ignore_ascii_case("password"))
                    || codex_meta
                        .and_then(|c| c.get("isSecret"))
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                let note_field_id = note_field_by_parent.get(key).cloned();
                let is_codex_other = note_field_id.is_some()
                    || codex_meta
                        .and_then(|c| c.get("isOther"))
                        .and_then(Value::as_bool)
                        .unwrap_or(false);

                if prop_type == "boolean" {
                    questions.push(UserQuestionItem {
                        id: key.clone(),
                        question: title,
                        header,
                        options: vec![
                            UserQuestionOption {
                                value: "true".to_string(),
                                label: "Yes".to_string(),
                                description: None,
                                is_recommended: false,
                            },
                            UserQuestionOption {
                                value: "false".to_string(),
                                label: "No".to_string(),
                                description: None,
                                is_recommended: false,
                            },
                        ],
                        is_multi_select: false,
                        allow_other: false,
                        custom_placeholder: None,
                        is_secret,
                        is_boolean: true,
                        is_numeric: false,
                        note_field_id,
                        other_sentinel_value: None,
                    });
                    continue;
                }

                let is_multi_select = prop_type == "array";
                let is_numeric = matches!(prop_type.as_str(), "integer" | "number");
                let option_source = if is_multi_select {
                    prop.get("items").and_then(Value::as_object).unwrap_or(prop)
                } else {
                    prop
                };
                let mut options = Vec::new();
                if let Some(one_of) = option_source
                    .get("oneOf")
                    .or_else(|| option_source.get("anyOf"))
                    .and_then(Value::as_array)
                {
                    for item in one_of {
                        if let Some(obj) = item.as_object() {
                            let val = obj
                                .get("const")
                                .and_then(Value::as_str)
                                .or_else(|| obj.get("title").and_then(Value::as_str))
                                .map(str::trim)
                                .filter(|s| !s.is_empty());
                            if let Some(val) = val {
                                let label = obj
                                    .get("title")
                                    .and_then(Value::as_str)
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .unwrap_or(val)
                                    .to_string();
                                let description = obj
                                    .get("description")
                                    .and_then(Value::as_str)
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .map(str::to_string);
                                let is_recommended = obj
                                    .get("isRecommended")
                                    .and_then(Value::as_bool)
                                    .unwrap_or(false);
                                options.push(UserQuestionOption {
                                    value: val.to_string(),
                                    label,
                                    description,
                                    is_recommended,
                                });
                            }
                        }
                    }
                } else if let Some(enum_vals) = option_source.get("enum").and_then(Value::as_array)
                {
                    let enum_names = option_source.get("enumNames").and_then(Value::as_array);
                    for (idx, val) in enum_vals.iter().enumerate() {
                        if let Some(s) = val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                            let label = enum_names
                                .and_then(|names| names.get(idx))
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|l| !l.is_empty())
                                .unwrap_or(s)
                                .to_string();
                            options.push(UserQuestionOption {
                                value: s.to_string(),
                                label,
                                description: None,
                                is_recommended: false,
                            });
                        }
                    }
                }

                // Fold Codex synthetic "None of the above" sentinel into the unified inline "Other" input.
                let mut other_sentinel_value = None;
                if is_codex_other && !options.is_empty() {
                    let mut filtered = Vec::with_capacity(options.len());
                    for opt in options {
                        if opt.value.eq_ignore_ascii_case("none of the above") {
                            other_sentinel_value = Some(opt.value);
                        } else {
                            filtered.push(opt);
                        }
                    }
                    options = filtered;
                }

                questions.push(UserQuestionItem {
                    id: key.clone(),
                    question: title,
                    header,
                    options,
                    is_multi_select,
                    allow_other: true,
                    custom_placeholder: None,
                    is_secret,
                    is_boolean: false,
                    is_numeric,
                    note_field_id,
                    other_sentinel_value,
                });
            }
        }

        if questions.is_empty() && mode != PendingQuestionMode::ElicitationUrl {
            let prompt_text = message
                .clone()
                .unwrap_or_else(|| "Enter your response".to_string());
            questions.push(UserQuestionItem {
                id: "answer".to_string(),
                question: prompt_text,
                header: None,
                options: Vec::new(),
                is_multi_select: false,
                allow_other: true,
                custom_placeholder: None,
                is_secret: false,
                is_boolean: false,
                is_numeric: false,
                note_field_id: None,
                other_sentinel_value: None,
            });
        }

        Self {
            id,
            mode,
            message,
            url,
            questions,
        }
    }
}

/// Paginated wire permission approval payload bounded inside the 256 KiB `approval.requested` frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaginatedPendingPermissionPayload {
    /// Optional upstream tool call ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    /// Optional canonical tool name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    /// Optional short tool call title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Optional tool call kind string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Optional short command/argument preview string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_preview: Option<String>,
    /// Selectable permission decision options (always immediately actionable).
    pub options: Vec<PermissionOption>,
    /// Catalog-level modified file summaries (without diff bodies).
    pub changed_files: Vec<ToolFileChangeSummary>,
    /// Complete detail part summaries for this approval.
    pub details: Vec<DetailPartSummary>,
    /// Page 1 of detail items fitting inline within the 256 KiB `approval.requested` frame.
    pub inline_detail: Vec<DetailPageItem>,
    /// `true` when additional detail pages remain via `session.entry.detail.get(target.kind="approval")`.
    pub has_more_detail: bool,
    /// Cursor for page 2+, or `null` when `has_more_detail` is `false`.
    pub next_detail_cursor: Option<DetailPageCursor>,
    /// Total uncompressed detail byte size across all parts.
    pub total_detail_bytes: u64,
}

/// Paginated wire cross-session dispatch approval payload bounded inside `approval.requested`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaginatedPendingCrossSessionDispatch {
    /// Unique dispatch request identifier.
    pub id: String,
    /// Optional calling session ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_session_id: Option<String>,
    /// Optional calling session title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_session_title: Option<String>,
    /// Optional target session ID when dispatching to an existing session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_session_id: Option<String>,
    /// Display title of the target session.
    pub target_session_title: String,
    /// Optional workspace path of the target session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_workspace_path: Option<String>,
    /// Optional project display name of the target session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_project_name: Option<String>,
    /// Page 1 UTF-8 slice of the delegated prompt.
    pub prompt: String,
    /// Byte slice descriptor for `prompt`.
    pub prompt_slice: TextByteSlice,
    /// Delegation chain guarding against recursion cycles.
    pub delegation_chain: Vec<String>,
    /// Current delegation depth (`>= 1`).
    pub delegation_depth: u32,
    /// Maximum allowed delegation depth (`>= 1`).
    pub max_delegation_depth: u32,
    /// Whether caller and target belong to the same project.
    pub is_same_project: bool,
    /// Whether approving will create a brand-new session.
    pub will_create_session: bool,
    /// `true` when additional prompt pages remain via `session.entry.detail.get(target.kind="approval")`.
    pub has_more_detail: bool,
    /// Cursor for page 2+, or `null` when `has_more_detail` is `false`.
    pub next_detail_cursor: Option<DetailPageCursor>,
    /// Total UTF-8 byte length of the full delegated prompt.
    pub total_detail_bytes: u64,
}

/// Paginated wire `approval.requested` event payload (`<= 256 KiB` outer envelope).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaginatedApprovalRequestedEvent {
    /// Unique approval correlation ID echoed in `approval.decide` and `DetailTarget::Approval`.
    pub approval_id: String,
    /// Optional owning node ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Target session ID awaiting approval.
    pub session_id: String,
    /// Optional originating side-branch ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_id: Option<String>,
    /// Approval prompt category (`permission`, `question`, or `cross_session_dispatch`).
    pub kind: super::ApprovalKind,
    /// UTC RFC 3339 timestamp when the approval arrived.
    pub received_at: String,
    /// Optional UTC RFC 3339 expiration timestamp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    /// Populated when `kind == ApprovalKind::Permission`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission: Option<PaginatedPendingPermissionPayload>,
    /// Populated when `kind == ApprovalKind::Question`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub question: Option<PendingQuestionPayload>,
    /// Populated when `kind == ApprovalKind::CrossSessionDispatch`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cross_session_dispatch: Option<PaginatedPendingCrossSessionDispatch>,
}
