//! Unified 256 KiB envelope-inclusive Catalog/Detail projector and paginator (`ADR 0007`).
//!
//! Used exclusively on the `acpd-daemon` network relay boundary while keeping in-process
//! `acpd-ffi` persistence events (`TranscriptEntry`, `SessionSnapshotEvent`, `SessionDelta`)
//! completely untouched.

use std::collections::{BTreeMap, HashMap};

use serde::Serialize;
use serde_json::{json, Map, Value};
use uuid::Uuid;

use crate::acp::{ContentBlock, ToolCallContent, ToolCallStatus};
use crate::hub::{
    ApprovalKind, ApprovalRequestedEvent, CatalogDeltaOp, CatalogEntry, CatalogPageCursor,
    CatalogQueuedPromptItem, CatalogSessionBranchPeekResult, CatalogSessionDelta,
    CatalogSessionSnapshot, DetailKind, DetailPageCursor, DetailPageItem, DetailPartSummary,
    DetailTarget, DetailTextEncoding, DiffTextSection, DiffTextSlice, EntryAssetSource, Envelope,
    LandedTraceCatalogEntry, PaginatedApprovalRequestedEvent, PaginatedPendingPermissionPayload,
    PendingPermissionPayload, QueuedPromptRecord, SessionDelta, SessionEntriesPageResult,
    SessionEntryDetailResult, SessionPortalAction, SessionPortalBranchRef, SessionPortalMeta,
    SessionPortalOutcome, SessionSnapshotEvent, TextByteSlice, ToolCallKind, ToolFileChangeSummary,
    ToolOutputOrigin, TranscriptDeltaOp, TranscriptEntry, MAX_WIRE_PAGE_BYTES,
    SNAPSHOT_MIN_ENTRIES_BUDGET_BYTES,
};
use crate::transfer::{base64_decoded_byte_size, sha256_base64_hex_and_size, Sha256};

/// Maximum number of running/settled entries tracked in [`CatalogProjectionState`] memory.
const MAX_TRACKED_ENTRIES: usize = 4_096;

/// Default maximum catalog entries returned per `session.entries.page` response.
pub const DEFAULT_CATALOG_PAGE_MAX_ENTRIES: u32 = 80;

/// Hard ceiling on `maxEntries` per `session.entries.page` response.
pub const HARD_CATALOG_PAGE_MAX_ENTRIES: u32 = 200;

/// Envelope metadata shell used to compute exact outer `Envelope` UTF-8 wire byte sizes.
#[derive(Debug, Clone)]
pub struct EnvelopeShell {
    /// Envelope `id` string.
    pub id: String,
    /// Envelope `type` string (e.g. `"session.snapshot"`, `"session.entries.page.result"`).
    pub message_type: String,
    /// Envelope UTC RFC 3339 `timestamp`.
    pub timestamp: String,
    /// Optional owning `nodeId`.
    pub node_id: Option<String>,
    /// Optional request `correlationId`.
    pub correlation_id: Option<String>,
}

impl EnvelopeShell {
    /// Wraps `payload` in an [`Envelope`] matching this shell's header fields.
    pub fn wrap<P: Serialize>(&self, payload: &P) -> Envelope {
        let mut env = Envelope::new(
            self.id.clone(),
            self.message_type.clone(),
            self.timestamp.clone(),
            serde_json::to_value(payload).unwrap_or(Value::Null),
        );
        env.node_id = self.node_id.clone();
        env.correlation_id = self.correlation_id.clone();
        env
    }

    /// Returns the exact serialized UTF-8 byte length of the outer [`Envelope`] wrapping `payload`.
    pub fn encoded_len<P: Serialize>(&self, payload: &P) -> usize {
        let env = self.wrap(payload);
        serde_json::to_vec(&env)
            .map(|v| v.len())
            .unwrap_or(usize::MAX)
    }
}

/// Extracted binary image metadata and source base64 located inside a transcript entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedEntryAsset {
    /// Deterministic per-entry asset identifier (e.g. `"img-0"`).
    pub asset_id: String,
    /// Image MIME type (e.g. `"image/png"`).
    pub mime_type: String,
    /// Raw RFC 4648 base64 string stored in memory.
    pub base64_data: String,
    /// Exact decoded binary byte length.
    pub byte_size: u64,
    /// 64-hex lowercase SHA-256 digest of the decoded binary bytes (used as HTTP `ETag`).
    pub sha256: String,
}

#[derive(Debug, Clone)]
struct TrackedPart {
    kind: DetailKind,
    part_generation: String,
    last_len: usize,
    last_sha256: String,
}

#[derive(Debug, Clone)]
struct TrackedEntry {
    detail_tag: String,
    last_content_sha256: String,
    parts: Vec<TrackedPart>,
    gen_kinds: HashMap<String, DetailKind>,
}

/// Stateful projector maintaining restart-safe opaque `detailTag` and `partGeneration` tokens
/// across running and settled entries (`ADR 0007 §4.1`).
#[derive(Debug)]
pub struct CatalogProjectionState {
    boot_id: String,
    live_seq: u64,
    tracked: HashMap<String, TrackedEntry>,
}

impl Default for CatalogProjectionState {
    fn default() -> Self {
        Self::new()
    }
}

impl CatalogProjectionState {
    /// Creates a new projector with a fresh 128-bit process `boot_id`.
    pub fn new() -> Self {
        let raw = Uuid::new_v4().simple().to_string();
        Self {
            boot_id: raw[..16].to_string(),
            live_seq: 0,
            tracked: HashMap::new(),
        }
    }

    /// Creates a new projector with an explicit `boot_id` (useful for deterministic tests).
    pub fn with_boot_id(boot_id: impl Into<String>) -> Self {
        Self {
            boot_id: boot_id.into(),
            live_seq: 0,
            tracked: HashMap::new(),
        }
    }

    /// Removes cached tracking state for all entries belonging to `session_id`.
    pub fn evict_session(&mut self, session_id: &str) {
        let prefix = format!("{session_id}/");
        self.tracked.retain(|k, _| !k.starts_with(&prefix));
    }

    fn next_live_token(&mut self) -> String {
        self.live_seq = self.live_seq.saturating_add(1);
        format!("live:{}:{}", self.boot_id, self.live_seq)
    }

    fn enforce_tracker_cap(&mut self) {
        if self.tracked.len() >= MAX_TRACKED_ENTRIES {
            // Bound memory deterministically without retaining stale entries indefinitely.
            let drop_count = self.tracked.len() / 4;
            let keys: Vec<String> = self.tracked.keys().take(drop_count).cloned().collect();
            for k in keys {
                self.tracked.remove(&k);
            }
        }
    }

    /// Projects a single [`TranscriptEntry`] at sequence `seq` into its strict [`CatalogEntry`].
    pub fn project_entry(
        &mut self,
        session_id: &str,
        entry: &TranscriptEntry,
        seq: u64,
    ) -> CatalogEntry {
        match entry {
            TranscriptEntry::UserPrompt {
                id,
                timestamp,
                text,
                attachments,
                invoked_skill_label,
                compat_notice,
                is_steered,
                source_session_id,
                source_session_title,
                delegation_depth,
                branch_id,
                detached,
                detached_at_epoch,
                ..
            } => CatalogEntry::UserPrompt {
                id: id.clone(),
                seq,
                timestamp: timestamp.clone(),
                text: text.clone(),
                text_slice: TextByteSlice::full(text),
                attachments: attachments.clone(),
                invoked_skill_label: invoked_skill_label.clone(),
                compat_notice: compat_notice.clone(),
                is_steered: *is_steered,
                source_session_id: source_session_id.clone(),
                source_session_title: source_session_title.clone(),
                delegation_depth: *delegation_depth,
                branch_id: branch_id.clone(),
                detached: *detached,
                detached_at_epoch: *detached_at_epoch,
            },
            TranscriptEntry::AssistantMessage {
                id,
                timestamp,
                text,
                is_streaming,
                message_id,
                agent_id,
                model_id,
                model_label,
                turn_usage,
                turn_duration_ms,
                branch_id,
                detached,
                detached_at_epoch,
                summary_of_branch_id,
                landed_by,
                merge_group_id,
                landed_trace,
            } => {
                let catalog_trace = landed_trace
                    .iter()
                    .enumerate()
                    .filter_map(|(t_idx, trace_item)| {
                        self.project_landed_trace_entry(session_id, id, trace_item, t_idx as u64)
                    })
                    .collect();
                CatalogEntry::AssistantMessage {
                    id: id.clone(),
                    seq,
                    timestamp: timestamp.clone(),
                    text: text.clone(),
                    text_slice: TextByteSlice::full(text),
                    is_streaming: *is_streaming,
                    message_id: message_id.clone(),
                    agent_id: agent_id.clone(),
                    model_id: model_id.clone(),
                    model_label: model_label.clone(),
                    turn_usage: turn_usage.clone(),
                    turn_duration_ms: *turn_duration_ms,
                    branch_id: branch_id.clone(),
                    detached: *detached,
                    detached_at_epoch: *detached_at_epoch,
                    summary_of_branch_id: summary_of_branch_id.clone(),
                    landed_by: *landed_by,
                    merge_group_id: merge_group_id.clone(),
                    landed_trace: catalog_trace,
                }
            }
            TranscriptEntry::ToolCall {
                id,
                timestamp,
                tool_call_id,
                title,
                kind,
                status,
                content,
                raw_input,
                raw_output,
                agent_id,
                branch_id,
                detached,
                detached_at_epoch,
                ..
            } => {
                let key = format!("{session_id}/{id}");
                let is_running =
                    matches!(status, ToolCallStatus::Pending | ToolCallStatus::InProgress);
                let extracted = extract_tool_call_parts(
                    session_id,
                    id,
                    None,
                    raw_input.as_ref(),
                    raw_output.as_ref(),
                    content,
                );
                let (detail_tag, _) = self.resolve_tags(&key, is_running, &extracted);
                let details = summarize_parts(&extracted);
                let changed_files = extract_changed_files(content);
                let tool_name = extract_canonical_tool_name(raw_input.as_ref(), title);
                let portal = project_session_portal(
                    tool_name.as_deref(),
                    *status,
                    raw_input.as_ref(),
                    raw_output.as_ref(),
                );
                CatalogEntry::ToolCall {
                    id: id.clone(),
                    seq,
                    timestamp: timestamp.clone(),
                    tool_call_id: tool_call_id.clone(),
                    title: title.clone(),
                    kind: ToolCallKind::from_raw(kind.as_deref()),
                    status: *status,
                    duration_ms: None,
                    changed_files,
                    details,
                    detail_tag,
                    agent_id: agent_id.clone(),
                    tool_name,
                    portal,
                    branch_id: branch_id.clone(),
                    detached: *detached,
                    detached_at_epoch: *detached_at_epoch,
                }
            }
            TranscriptEntry::Thought {
                id,
                timestamp,
                text,
                started_at,
                completed_at,
                agent_id,
                model_id,
                model_label,
                branch_id,
                detached,
                detached_at_epoch,
            } => {
                let key = format!("{session_id}/{id}");
                let is_running = completed_at.is_none();
                let extracted = extract_thought_parts(text);
                let (detail_tag, _) = self.resolve_tags(&key, is_running, &extracted);
                let details = summarize_parts(&extracted);
                let duration_ms = compute_duration_ms(started_at, completed_at.as_deref());
                CatalogEntry::Thought {
                    id: id.clone(),
                    seq,
                    timestamp: timestamp.clone(),
                    started_at: started_at.clone(),
                    completed_at: completed_at.clone(),
                    duration_ms,
                    details,
                    detail_tag,
                    agent_id: agent_id.clone(),
                    model_id: model_id.clone(),
                    model_label: model_label.clone(),
                    branch_id: branch_id.clone(),
                    detached: *detached,
                    detached_at_epoch: *detached_at_epoch,
                }
            }
            TranscriptEntry::LocalShell {
                id,
                timestamp,
                command,
                working_directory,
                stdout,
                stderr,
                exit_code,
                is_running,
                shared_with_agent,
                context_delivered,
                duration_ms,
                branch_id,
                detached,
                detached_at_epoch,
            } => {
                let key = format!("{session_id}/{id}");
                let extracted = extract_local_shell_parts(stdout, stderr);
                let (detail_tag, _) = self.resolve_tags(&key, *is_running, &extracted);
                let details = summarize_parts(&extracted);
                CatalogEntry::LocalShell {
                    id: id.clone(),
                    seq,
                    timestamp: timestamp.clone(),
                    command: command.clone(),
                    working_directory: working_directory.clone(),
                    exit_code: *exit_code,
                    is_running: *is_running,
                    duration_ms: *duration_ms,
                    shared_with_agent: *shared_with_agent,
                    context_delivered: *context_delivered,
                    details,
                    detail_tag,
                    branch_id: branch_id.clone(),
                    detached: *detached,
                    detached_at_epoch: *detached_at_epoch,
                }
            }
            TranscriptEntry::ProviderHandoff {
                id,
                timestamp,
                from_agent_id,
                to_agent_id,
                to_agent_name,
                to_model_label,
                summary_note,
                branch_id,
                detached,
                detached_at_epoch,
            } => CatalogEntry::ProviderHandoff {
                id: id.clone(),
                seq,
                timestamp: timestamp.clone(),
                from_agent_id: from_agent_id.clone(),
                to_agent_id: to_agent_id.clone(),
                to_agent_name: to_agent_name.clone(),
                to_model_label: to_model_label.clone(),
                summary_note: summary_note.clone(),
                branch_id: branch_id.clone(),
                detached: *detached,
                detached_at_epoch: *detached_at_epoch,
            },
            TranscriptEntry::Compaction {
                id,
                timestamp,
                status,
                trigger,
                summary,
                tokens_before,
                tokens_after,
                error,
                branch_id,
                detached,
                detached_at_epoch,
            } => CatalogEntry::Compaction {
                id: id.clone(),
                seq,
                timestamp: timestamp.clone(),
                status: *status,
                trigger: *trigger,
                summary: summary.clone(),
                summary_slice: summary.as_deref().map(TextByteSlice::full),
                tokens_before: *tokens_before,
                tokens_after: *tokens_after,
                error: error.clone(),
                branch_id: branch_id.clone(),
                detached: *detached,
                detached_at_epoch: *detached_at_epoch,
            },
            TranscriptEntry::ChildCompletion {
                id,
                timestamp,
                child_session_id,
                child_title,
                source_node_id,
                status,
                summary,
                error,
                branch_id,
                detached,
                detached_at_epoch,
            } => CatalogEntry::ChildCompletion {
                id: id.clone(),
                seq,
                timestamp: timestamp.clone(),
                child_session_id: child_session_id.clone(),
                child_title: child_title.clone(),
                source_node_id: source_node_id.clone(),
                status: *status,
                summary: summary.clone(),
                summary_slice: summary.as_deref().map(TextByteSlice::full),
                error: error.clone(),
                branch_id: branch_id.clone(),
                detached: *detached,
                detached_at_epoch: *detached_at_epoch,
            },
        }
    }

    fn project_landed_trace_entry(
        &mut self,
        session_id: &str,
        parent_entry_id: &str,
        trace_entry: &TranscriptEntry,
        seq: u64,
    ) -> Option<LandedTraceCatalogEntry> {
        match trace_entry {
            TranscriptEntry::Thought {
                id,
                timestamp,
                text,
                started_at,
                completed_at,
                agent_id,
                model_id,
                model_label,
                branch_id,
                detached,
                detached_at_epoch,
            } => {
                let key = format!("{session_id}/{parent_entry_id}/{id}");
                let extracted = extract_thought_parts(text);
                let (detail_tag, _) = self.resolve_tags(&key, false, &extracted);
                let details = summarize_parts(&extracted);
                let duration_ms = compute_duration_ms(started_at, completed_at.as_deref());
                Some(LandedTraceCatalogEntry::Thought {
                    id: id.clone(),
                    seq,
                    timestamp: timestamp.clone(),
                    started_at: started_at.clone(),
                    completed_at: completed_at.clone(),
                    duration_ms,
                    details,
                    detail_tag,
                    agent_id: agent_id.clone(),
                    model_id: model_id.clone(),
                    model_label: model_label.clone(),
                    branch_id: branch_id.clone(),
                    detached: *detached,
                    detached_at_epoch: *detached_at_epoch,
                })
            }
            TranscriptEntry::ToolCall {
                id,
                timestamp,
                tool_call_id,
                title,
                kind,
                status,
                content,
                raw_input,
                raw_output,
                agent_id,
                branch_id,
                detached,
                detached_at_epoch,
                ..
            } => {
                let key = format!("{session_id}/{parent_entry_id}/{id}");
                let extracted = extract_tool_call_parts(
                    session_id,
                    parent_entry_id,
                    Some(id),
                    raw_input.as_ref(),
                    raw_output.as_ref(),
                    content,
                );
                let (detail_tag, _) = self.resolve_tags(&key, false, &extracted);
                let details = summarize_parts(&extracted);
                let changed_files = extract_changed_files(content);
                let tool_name = extract_canonical_tool_name(raw_input.as_ref(), title);
                let portal = project_session_portal(
                    tool_name.as_deref(),
                    *status,
                    raw_input.as_ref(),
                    raw_output.as_ref(),
                );
                Some(LandedTraceCatalogEntry::ToolCall {
                    id: id.clone(),
                    seq,
                    timestamp: timestamp.clone(),
                    tool_call_id: tool_call_id.clone(),
                    title: title.clone(),
                    kind: ToolCallKind::from_raw(kind.as_deref()),
                    status: *status,
                    duration_ms: None,
                    changed_files,
                    details,
                    detail_tag,
                    agent_id: agent_id.clone(),
                    tool_name,
                    portal,
                    branch_id: branch_id.clone(),
                    detached: *detached,
                    detached_at_epoch: *detached_at_epoch,
                })
            }
            _ => None,
        }
    }

    /// Computes `(detail_tag, part_generations)` for an entry's extracted parts, preserving
    /// `partGeneration` on strict prefix appends and bumping it on non-prefix replacements.
    fn resolve_tags(
        &mut self,
        key: &str,
        is_running: bool,
        parts: &[RawDetailPart],
    ) -> (String, Vec<String>) {
        if parts.is_empty() {
            if !is_running {
                self.tracked.remove(key);
                return ("empty".to_string(), Vec::new());
            }
            if let Some(prev) = self.tracked.get(key) {
                if prev.last_content_sha256 == "empty" && prev.parts.is_empty() {
                    return (prev.detail_tag.clone(), Vec::new());
                }
            }
            let tag = self.next_live_token();
            self.enforce_tracker_cap();
            self.tracked.insert(
                key.to_string(),
                TrackedEntry {
                    detail_tag: tag.clone(),
                    last_content_sha256: "empty".to_string(),
                    parts: Vec::new(),
                    gen_kinds: HashMap::new(),
                },
            );
            return (tag, Vec::new());
        }

        let mut whole_hasher = Sha256::new();
        let mut part_hashes = Vec::with_capacity(parts.len());
        for p in parts {
            let h = p.content_sha256();
            whole_hasher.update(p.kind_tag().as_bytes());
            whole_hasher.update(b":");
            whole_hasher.update(h.as_bytes());
            whole_hasher.update(b"\n");
            part_hashes.push(h);
        }
        let whole_sha = whole_hasher.finalize_hex();

        if !is_running {
            let detail_tag = format!("sha256:{}", &whole_sha[..16]);
            let gens: Vec<String> = part_hashes
                .iter()
                .map(|h| format!("sha256:{}", &h[..16]))
                .collect();
            self.tracked.remove(key);
            return (detail_tag, gens);
        }

        // Running entry: detect strict prefix preservation vs non-prefix full replacement.
        let prev_entry = self.tracked.get(key).cloned();
        let mut next_parts = Vec::with_capacity(parts.len());
        let mut gens = Vec::with_capacity(parts.len());

        for (idx, part) in parts.iter().enumerate() {
            let cur_len = part.linear_byte_len();
            let cur_sha = &part_hashes[idx];
            let prev_part = prev_entry
                .as_ref()
                .and_then(|e| e.parts.get(idx))
                .filter(|pp| pp.kind == part.kind());

            let part_gen = if let Some(pp) = prev_part {
                let unchanged = cur_len == pp.last_len && cur_sha == &pp.last_sha256;
                let prefix_extended = cur_len > pp.last_len
                    && part.prefix_sha256_matches(pp.last_len, &pp.last_sha256);
                if unchanged || prefix_extended {
                    pp.part_generation.clone()
                } else {
                    self.next_live_token()
                }
            } else {
                self.next_live_token()
            };

            gens.push(part_gen.clone());
            next_parts.push(TrackedPart {
                kind: part.kind(),
                part_generation: part_gen,
                last_len: cur_len,
                last_sha256: cur_sha.clone(),
            });
        }

        let detail_tag = match prev_entry {
            Some(ref prev) if prev.last_content_sha256 == whole_sha => prev.detail_tag.clone(),
            _ => self.next_live_token(),
        };

        let mut gen_kinds = prev_entry
            .as_ref()
            .map(|e| e.gen_kinds.clone())
            .unwrap_or_default();
        if gen_kinds.len() > 64 {
            gen_kinds.clear();
        }
        for (p, g) in parts.iter().zip(gens.iter()) {
            gen_kinds.insert(g.clone(), p.kind());
        }

        self.enforce_tracker_cap();
        self.tracked.insert(
            key.to_string(),
            TrackedEntry {
                detail_tag: detail_tag.clone(),
                last_content_sha256: whole_sha,
                parts: next_parts,
                gen_kinds,
            },
        );
        (detail_tag, gens)
    }

    /// Builds a strict `<= 256 KiB` outer-envelope [`CatalogSessionSnapshot`] from an internal
    /// [`SessionSnapshotEvent`] (`ADR 0007 §4.3, §4.4`).
    pub fn build_catalog_snapshot(
        &mut self,
        snapshot: &SessionSnapshotEvent,
        shell: &EnvelopeShell,
    ) -> Result<CatalogSessionSnapshot, crate::hub::CatalogErrorCode> {
        let session_id = &snapshot.header.id;
        let total = snapshot.entries.len() as u64;
        let touched_files = aggregate_touched_files(&snapshot.entries);
        let pending_approval_ids = snapshot
            .pending_approvals
            .iter()
            .map(|a| a.approval_id.clone())
            .collect();

        let mut out = CatalogSessionSnapshot {
            header: snapshot.header.clone(),
            seq: snapshot.seq,
            acp_session_id: snapshot.acp_session_id.clone(),
            provider_sessions: snapshot.provider_affinities.clone(),
            mainline_epoch: snapshot.mainline_epoch,
            side_branches: snapshot.side_branches.clone(),
            branch_handles: snapshot.branch_handles.clone(),
            entries: Vec::new(),
            total_entry_count: total,
            has_more_before: total > 0,
            next_before_cursor: (total > 0).then_some(CatalogPageCursor {
                entry_seq: total,
                text_end_byte: None,
            }),
            pending_approval_ids,
            bypass_permissions: snapshot.bypass_permissions,
            config_options: snapshot.config_options.clone(),
            available_commands: snapshot.available_commands.clone(),
            plan: snapshot.plan.clone(),
            active_goal: snapshot.goal.clone(),
            usage: snapshot.usage.clone(),
            last_stop_reason: None,
            error: None,
            recovery_notice: None,
            deleted_file_paths: Vec::new(),
            queued_prompts: snapshot
                .queued_prompts
                .iter()
                .map(project_queued_prompt)
                .collect(),
            is_queue_paused: snapshot.is_queue_paused,
            queue_pause_reason: snapshot.queue_pause_reason.clone(),
            steer_phase: snapshot.steer_phase,
            steer_buffer: snapshot
                .steer_buffer
                .iter()
                .map(project_queued_prompt)
                .collect(),
            background_tasks: snapshot.background_tasks.clone(),
            touched_files,
        };

        let base_bytes = shell.encoded_len(&out);
        if base_bytes > MAX_WIRE_PAGE_BYTES {
            return Err(crate::hub::CatalogErrorCode::PayloadTooLarge);
        }

        if total == 0 {
            out.has_more_before = false;
            out.next_before_cursor = None;
            return Ok(out);
        }

        // ADR 0007 §4.3: if non-entry metadata leaves < 16 KiB, return empty entries with
        // `hasMoreBefore: true` so the client immediately paginates via `session.entries.page`.
        if MAX_WIRE_PAGE_BYTES.saturating_sub(base_bytes) < SNAPSHOT_MIN_ENTRIES_BUDGET_BYTES {
            return Ok(out);
        }

        let (entries, has_more_before, next_before_cursor) = self
            .pack_catalog_entries_reverse_window(
                session_id,
                total,
                0,
                &snapshot.entries,
                None,
                DEFAULT_CATALOG_PAGE_MAX_ENTRIES,
                |cand_entries, cand_has_more, cand_cursor| {
                    let mut probe = out.clone();
                    probe.entries = cand_entries;
                    probe.has_more_before = cand_has_more;
                    probe.next_before_cursor = cand_cursor;
                    shell.encoded_len(&probe)
                },
            )?;

        out.entries = entries;
        out.has_more_before = has_more_before;
        out.next_before_cursor = next_before_cursor;
        Ok(out)
    }

    /// Builds a strict `<= 256 KiB` outer-envelope [`SessionEntriesPageResult`] paginating
    /// backward from `before_cursor` over a full entry slice (`ADR 0007 §4.3`).
    pub fn build_catalog_entries_page(
        &mut self,
        session_id: &str,
        all_entries: &[TranscriptEntry],
        before_cursor: Option<&CatalogPageCursor>,
        max_entries: Option<u32>,
        shell: &EnvelopeShell,
    ) -> Result<SessionEntriesPageResult, crate::hub::CatalogErrorCode> {
        self.build_catalog_entries_page_from_window(
            session_id,
            all_entries.len() as u64,
            0,
            all_entries,
            before_cursor,
            max_entries,
            shell,
        )
    }

    /// Builds a strict `<= 256 KiB` outer-envelope [`SessionEntriesPageResult`] from a bounded
    /// entry window `[window_base_seq .. window_base_seq + window_entries.len())` without cloning
    /// the entire session history (`ADR 0007 §4.3`).
    #[allow(clippy::too_many_arguments)]
    pub fn build_catalog_entries_page_from_window(
        &mut self,
        session_id: &str,
        total_entry_count: u64,
        window_base_seq: u64,
        window_entries: &[TranscriptEntry],
        before_cursor: Option<&CatalogPageCursor>,
        max_entries: Option<u32>,
        shell: &EnvelopeShell,
    ) -> Result<SessionEntriesPageResult, crate::hub::CatalogErrorCode> {
        let limit = max_entries
            .unwrap_or(DEFAULT_CATALOG_PAGE_MAX_ENTRIES)
            .clamp(1, HARD_CATALOG_PAGE_MAX_ENTRIES);

        // Validate cursor invariants up front against the supplied window.
        if let Some(cur) = before_cursor {
            match cur.text_end_byte {
                None => {
                    if cur.entry_seq > total_entry_count {
                        return Err(crate::hub::CatalogErrorCode::InvalidCursor);
                    }
                }
                Some(end_byte) => {
                    let Some(local_u64) = cur.entry_seq.checked_sub(window_base_seq) else {
                        return Err(crate::hub::CatalogErrorCode::InvalidCursor);
                    };
                    let idx = usize::try_from(local_u64)
                        .map_err(|_| crate::hub::CatalogErrorCode::InvalidCursor)?;
                    let entry = window_entries
                        .get(idx)
                        .ok_or(crate::hub::CatalogErrorCode::InvalidCursor)?;
                    let Some(prose) = entry_sliceable_prose(entry) else {
                        return Err(crate::hub::CatalogErrorCode::InvalidCursor);
                    };
                    let end = usize::try_from(end_byte)
                        .map_err(|_| crate::hub::CatalogErrorCode::InvalidCursor)?;
                    if end == 0 || end > prose.len() || !prose.is_char_boundary(end) {
                        return Err(crate::hub::CatalogErrorCode::InvalidCursor);
                    }
                }
            }
        }

        let (entries, has_more_before, next_before_cursor) = self
            .pack_catalog_entries_reverse_window(
                session_id,
                total_entry_count,
                window_base_seq,
                window_entries,
                before_cursor,
                limit,
                |cand_entries, cand_has_more, cand_cursor| {
                    let probe = SessionEntriesPageResult {
                        session_id: session_id.to_string(),
                        entries: cand_entries,
                        total_entry_count,
                        has_more_before: cand_has_more,
                        next_before_cursor: cand_cursor,
                    };
                    shell.encoded_len(&probe)
                },
            )?;

        Ok(SessionEntriesPageResult {
            session_id: session_id.to_string(),
            entries,
            total_entry_count,
            has_more_before,
            next_before_cursor,
        })
    }

    /// Core reverse catalog packer shared identically by `session.snapshot` and
    /// `session.entries.page.result`, operating on a bounded window `[window_base_seq ..)`.
    #[allow(clippy::too_many_arguments)]
    fn pack_catalog_entries_reverse_window<F>(
        &mut self,
        session_id: &str,
        total_entry_count: u64,
        window_base_seq: u64,
        window_entries: &[TranscriptEntry],
        before_cursor: Option<&CatalogPageCursor>,
        max_entries: u32,
        measure: F,
    ) -> Result<(Vec<CatalogEntry>, bool, Option<CatalogPageCursor>), crate::hub::CatalogErrorCode>
    where
        F: Fn(Vec<CatalogEntry>, bool, Option<CatalogPageCursor>) -> usize,
    {
        if total_entry_count == 0 || window_entries.is_empty() {
            return Ok((Vec::new(), false, None));
        }

        // Handle continuation inside a multi-page sliced prose entry first.
        if let Some(cur) = before_cursor {
            if let Some(end_byte_u64) = cur.text_end_byte {
                let local_idx = cur
                    .entry_seq
                    .checked_sub(window_base_seq)
                    .and_then(|v| usize::try_from(v).ok())
                    .ok_or(crate::hub::CatalogErrorCode::InvalidCursor)?;
                let entry = window_entries
                    .get(local_idx)
                    .ok_or(crate::hub::CatalogErrorCode::InvalidCursor)?;
                let end_byte = end_byte_u64 as usize;
                let full_proj = self.project_entry(session_id, entry, cur.entry_seq);
                let (sliced, next_cursor) =
                    slice_catalog_entry_backward(&full_proj, end_byte, |cand, next_cur| {
                        let has_more = next_cur.is_some();
                        measure(vec![cand], has_more, next_cur) <= MAX_WIRE_PAGE_BYTES
                    })?;
                let has_more = next_cursor.is_some();
                return Ok((vec![sliced], has_more, next_cursor));
            }
        }

        let start_exclusive_global = before_cursor
            .map(|c| c.entry_seq.min(total_entry_count))
            .unwrap_or(total_entry_count);
        if start_exclusive_global == 0 {
            return Ok((Vec::new(), false, None));
        }

        let mut local_idx = start_exclusive_global
            .saturating_sub(window_base_seq)
            .min(window_entries.len() as u64) as usize;
        if local_idx == 0 {
            let next_cur = (window_base_seq > 0).then_some(CatalogPageCursor {
                entry_seq: window_base_seq,
                text_end_byte: None,
            });
            return Ok((Vec::new(), next_cur.is_some(), next_cur));
        }

        let mut packed_rev: Vec<CatalogEntry> = Vec::new();

        while local_idx > 0 && (packed_rev.len() as u32) < max_entries {
            local_idx -= 1;
            let global_seq = window_base_seq + local_idx as u64;
            let candidate = self.project_entry(session_id, &window_entries[local_idx], global_seq);
            let mut trial = Vec::with_capacity(packed_rev.len() + 1);
            trial.push(candidate.clone());
            for existing in packed_rev.iter().rev() {
                trial.push(existing.clone());
            }
            let next_cur_if_stop = (global_seq > 0).then_some(CatalogPageCursor {
                entry_seq: global_seq,
                text_end_byte: None,
            });
            let bytes = measure(trial, next_cur_if_stop.is_some(), next_cur_if_stop);
            if bytes <= MAX_WIRE_PAGE_BYTES {
                packed_rev.push(candidate);
                continue;
            }

            if !packed_rev.is_empty() {
                // Page already has entries; stop before `global_seq` so `global_seq` starts the next page.
                packed_rev.reverse();
                let next_cursor = Some(CatalogPageCursor {
                    entry_seq: global_seq + 1,
                    text_end_byte: None,
                });
                return Ok((packed_rev, true, next_cursor));
            }

            // Single entry alone exceeds MAX_WIRE_PAGE_BYTES -> slice prose backward cleanly.
            if let Some(full_len) = catalog_entry_prose_len(&candidate) {
                let (sliced, next_cursor) =
                    slice_catalog_entry_backward(&candidate, full_len, |cand, next_cur| {
                        measure(vec![cand], next_cur.is_some(), next_cur) <= MAX_WIRE_PAGE_BYTES
                    })?;
                return Ok((vec![sliced], next_cursor.is_some(), next_cursor));
            }

            return Err(crate::hub::CatalogErrorCode::PayloadTooLarge);
        }

        packed_rev.reverse();
        let remaining_global = window_base_seq + local_idx as u64;
        let next_cursor = (remaining_global > 0).then_some(CatalogPageCursor {
            entry_seq: remaining_global,
            text_end_byte: None,
        });
        Ok((packed_rev, next_cursor.is_some(), next_cursor))
    }

    /// Builds a strict `<= 256 KiB` outer-envelope [`SessionEntryDetailResult`] for either a
    /// transcript entry (top-level or `landedTrace`) or an active pending approval (`ADR 0007 §4.5`).
    #[allow(clippy::too_many_arguments)]
    pub fn build_entry_detail_page(
        &mut self,
        session_id: &str,
        target: &DetailTarget,
        source: DetailSourceRef<'_>,
        kinds_filter: Option<&[DetailKind]>,
        cursor: Option<&DetailPageCursor>,
        if_none_match_tag: Option<&str>,
        shell: &EnvelopeShell,
    ) -> Result<SessionEntryDetailResult, crate::hub::CatalogErrorCode> {
        let (tracker_key, is_running, mut parts) = match source {
            DetailSourceRef::Entry {
                entry,
                entry_id,
                trace_entry_id,
            } => {
                let key = match trace_entry_id {
                    Some(tid) => format!("{session_id}/{entry_id}/{tid}"),
                    None => format!("{session_id}/{entry_id}"),
                };
                match entry {
                    TranscriptEntry::ToolCall {
                        status,
                        content,
                        raw_input,
                        raw_output,
                        ..
                    } => {
                        let running = trace_entry_id.is_none()
                            && matches!(
                                status,
                                ToolCallStatus::Pending | ToolCallStatus::InProgress
                            );
                        let p = extract_tool_call_parts(
                            session_id,
                            entry_id,
                            trace_entry_id,
                            raw_input.as_ref(),
                            raw_output.as_ref(),
                            content,
                        );
                        (key, running, p)
                    }
                    TranscriptEntry::Thought {
                        text, completed_at, ..
                    } => {
                        let running = trace_entry_id.is_none() && completed_at.is_none();
                        (key, running, extract_thought_parts(text))
                    }
                    TranscriptEntry::LocalShell {
                        stdout,
                        stderr,
                        is_running,
                        ..
                    } => (key, *is_running, extract_local_shell_parts(stdout, stderr)),
                    _ => (key, false, Vec::new()),
                }
            }
            DetailSourceRef::Approval(approval) => {
                let key = format!("{session_id}/approval/{}", approval.approval_id);
                let p = extract_approval_parts(session_id, approval);
                (key, false, p)
            }
        };

        let prev_gen_kinds = self
            .tracked
            .get(&tracker_key)
            .map(|e| e.gen_kinds.clone())
            .unwrap_or_default();
        let (detail_tag, all_part_gens) = self.resolve_tags(&tracker_key, is_running, &parts);

        // Apply optional `kinds` filter while preserving per-part generations cleanly.
        let filtered_parts: Vec<(RawDetailPart, String)> = parts
            .drain(..)
            .zip(all_part_gens)
            .filter(|(p, _)| {
                kinds_filter
                    .map(|allow| allow.contains(&p.kind()))
                    .unwrap_or(true)
            })
            .collect();

        if cursor.is_none() && if_none_match_tag == Some(detail_tag.as_str()) {
            return Ok(SessionEntryDetailResult {
                session_id: session_id.to_string(),
                target: target.clone(),
                detail_tag,
                not_modified: true,
                reset_to_start: false,
                items: Vec::new(),
                has_more: false,
                next_cursor: None,
            });
        }

        if filtered_parts.is_empty() {
            return Err(crate::hub::CatalogErrorCode::DetailNotAvailable);
        }

        let mut reset_to_start = false;
        let (cur_part_idx, cur_offset, first_item_replaced) = match cursor {
            None => (0usize, 0usize, false),
            Some(c) => {
                let p_idx = c.part_index as usize;
                if p_idx >= filtered_parts.len() {
                    reset_to_start = true;
                    (0usize, 0usize, false)
                } else {
                    let (ref part, ref gen_token) = filtered_parts[p_idx];
                    if c.part_generation != *gen_token {
                        let kind_changed = prev_gen_kinds
                            .get(&c.part_generation)
                            .is_some_and(|&prev_kind| prev_kind != part.kind());
                        let shifted_elsewhere = filtered_parts
                            .iter()
                            .enumerate()
                            .any(|(j, (_, g))| j != p_idx && *g == c.part_generation);
                        if kind_changed || shifted_elsewhere {
                            // ADR 0007 §4.5 case 3: part list restructured -> reset to (0, 0).
                            reset_to_start = true;
                            (0usize, 0usize, false)
                        } else {
                            // ADR 0007 §4.5 case 2: non-prefix full replacement -> offset 0 with replaced: true.
                            (p_idx, 0usize, true)
                        }
                    } else {
                        let off = usize::try_from(c.byte_offset)
                            .map_err(|_| crate::hub::CatalogErrorCode::InvalidCursor)?;
                        if !part.is_valid_offset(off) {
                            return Err(crate::hub::CatalogErrorCode::InvalidCursor);
                        }
                        (p_idx, off, false)
                    }
                }
            }
        };

        let (items, next_cursor) = pack_detail_parts_into_budget(
            &filtered_parts,
            cur_part_idx,
            cur_offset,
            first_item_replaced,
            true,
            |cand_items, cand_next| {
                let probe = SessionEntryDetailResult {
                    session_id: session_id.to_string(),
                    target: target.clone(),
                    detail_tag: detail_tag.clone(),
                    not_modified: false,
                    reset_to_start,
                    items: cand_items,
                    has_more: cand_next.is_some(),
                    next_cursor: cand_next,
                };
                shell.encoded_len(&probe) <= MAX_WIRE_PAGE_BYTES
            },
        )?;

        Ok(SessionEntryDetailResult {
            session_id: session_id.to_string(),
            target: target.clone(),
            detail_tag,
            not_modified: false,
            reset_to_start,
            items,
            has_more: next_cursor.is_some(),
            next_cursor,
        })
    }

    /// Converts an internal [`ApprovalRequestedEvent`] into a strict `<= 256 KiB` outer-envelope
    /// [`PaginatedApprovalRequestedEvent`] with inline page 1 (`ADR 0007 §4.7`).
    pub fn build_paginated_approval_requested(
        &mut self,
        event: &ApprovalRequestedEvent,
        shell: &EnvelopeShell,
    ) -> Result<PaginatedApprovalRequestedEvent, crate::hub::CatalogErrorCode> {
        match event.kind {
            ApprovalKind::Question => {
                // Convert raw in-process ACP `ElicitationRequest` JSON into the canonical wire
                // `PendingQuestionPayload` strictly at the network relay boundary (`ADR 0007 §2.2, §4.7`).
                let question = match event.question.as_ref() {
                    Some(raw) => {
                        let Some(obj) = raw.as_object() else {
                            return Err(crate::hub::CatalogErrorCode::InvalidPayload);
                        };
                        let has_elicitation_key = [
                            "requestedSchema",
                            "url",
                            "message",
                            "mode",
                            "elicitationId",
                            "toolCallId",
                        ]
                        .iter()
                        .any(|k| obj.contains_key(*k));
                        if !has_elicitation_key {
                            return Err(crate::hub::CatalogErrorCode::InvalidPayload);
                        }
                        let elicit =
                            serde_json::from_value::<crate::acp::ElicitationRequest>(raw.clone())
                                .map_err(|_| crate::hub::CatalogErrorCode::InvalidPayload)?;
                        Some(crate::hub::PendingQuestionPayload::from_elicitation(
                            &elicit,
                            &event.approval_id,
                        ))
                    }
                    None => None,
                };
                let out = PaginatedApprovalRequestedEvent {
                    approval_id: event.approval_id.clone(),
                    node_id: event.node_id.clone(),
                    session_id: event.session_id.clone(),
                    branch_id: event.branch_id.clone(),
                    kind: ApprovalKind::Question,
                    received_at: event.received_at.clone(),
                    expires_at: event.expires_at.clone(),
                    permission: None,
                    question,
                    cross_session_dispatch: None,
                };
                if shell.encoded_len(&out) > MAX_WIRE_PAGE_BYTES {
                    return Err(crate::hub::CatalogErrorCode::PayloadTooLarge);
                }
                Ok(out)
            }
            ApprovalKind::Permission => {
                let perm = event
                    .permission
                    .as_ref()
                    .ok_or(crate::hub::CatalogErrorCode::InvalidPayload)?;
                let parts = extract_permission_parts(&event.session_id, &event.approval_id, perm);
                let tracker_key = format!("{}/approval/{}", event.session_id, event.approval_id);
                let (_, part_gens) = self.resolve_tags(&tracker_key, false, &parts);
                let details = summarize_parts(&parts);
                let total_detail_bytes: u64 = details.iter().map(|d| d.byte_size).sum();
                let changed_files = extract_permission_changed_files(perm);

                let base_perm =
                    |inline_detail: Vec<DetailPageItem>,
                     has_more: bool,
                     next_cur: Option<DetailPageCursor>| {
                        PaginatedApprovalRequestedEvent {
                            approval_id: event.approval_id.clone(),
                            node_id: event.node_id.clone(),
                            session_id: event.session_id.clone(),
                            branch_id: event.branch_id.clone(),
                            kind: ApprovalKind::Permission,
                            received_at: event.received_at.clone(),
                            expires_at: event.expires_at.clone(),
                            permission: Some(PaginatedPendingPermissionPayload {
                                tool_call_id: perm.tool_call_id.clone(),
                                tool_name: perm.tool_name.clone(),
                                title: perm.title.clone(),
                                kind: perm.kind.clone(),
                                command_preview: perm.command_preview.clone(),
                                options: perm.options.clone(),
                                changed_files: changed_files.clone(),
                                details: details.clone(),
                                inline_detail,
                                has_more_detail: has_more,
                                next_detail_cursor: next_cur,
                                total_detail_bytes,
                            }),
                            question: None,
                            cross_session_dispatch: None,
                        }
                    };

                let part_pairs: Vec<(RawDetailPart, String)> =
                    parts.into_iter().zip(part_gens).collect();
                let (inline_items, next_cursor) = pack_detail_parts_into_budget(
                    &part_pairs,
                    0,
                    0,
                    false,
                    false,
                    |cand_items, cand_next| {
                        let probe = base_perm(cand_items, cand_next.is_some(), cand_next);
                        shell.encoded_len(&probe) <= MAX_WIRE_PAGE_BYTES
                    },
                )?;

                let final_event = base_perm(inline_items, next_cursor.is_some(), next_cursor);
                if shell.encoded_len(&final_event) > MAX_WIRE_PAGE_BYTES {
                    return Err(crate::hub::CatalogErrorCode::PayloadTooLarge);
                }
                Ok(final_event)
            }
            ApprovalKind::CrossSessionDispatch => Err(crate::hub::CatalogErrorCode::InvalidPayload),
        }
    }

    /// Projects a `session.branch.peek.result` payload into strict catalog form (`<= 256 KiB`).
    pub fn project_branch_peek_result(
        &mut self,
        session_id: &str,
        mainline_epoch: u64,
        mainline_delta: &[TranscriptEntry],
        sibling_summaries: Vec<crate::hub::SideBranchSummaryIndex>,
        peer_entries: Option<&[TranscriptEntry]>,
    ) -> CatalogSessionBranchPeekResult {
        let catalog_mainline = mainline_delta
            .iter()
            .enumerate()
            .map(|(idx, e)| self.project_entry(session_id, e, idx as u64))
            .collect();
        let catalog_peer = peer_entries.map(|entries| {
            entries
                .iter()
                .enumerate()
                .map(|(idx, e)| self.project_entry(session_id, e, idx as u64))
                .collect()
        });
        CatalogSessionBranchPeekResult {
            session_id: session_id.to_string(),
            mainline_epoch,
            mainline_delta: catalog_mainline,
            sibling_summaries,
            peer_entries: catalog_peer,
        }
    }

    /// Projects a single live [`TranscriptEntry`] into its catalog patch delta op
    /// (`tool_call_patch`, `thought_patch`, or `local_shell_patch`) when flushing a deferred
    /// running-entry throttle marker (`ADR 0007 §4.4`).
    pub fn project_single_running_patch(
        &mut self,
        session_id: &str,
        entry: &TranscriptEntry,
        seq: u64,
    ) -> Option<CatalogDeltaOp> {
        match self.project_entry(session_id, entry, seq) {
            CatalogEntry::ToolCall {
                id,
                tool_call_id,
                title,
                kind,
                status,
                duration_ms,
                changed_files,
                details,
                detail_tag,
                tool_name,
                portal,
                ..
            } => Some(CatalogDeltaOp::ToolCallPatch {
                entry_id: id,
                tool_call_id,
                title: Some(title),
                kind: Some(kind),
                status: Some(status),
                duration_ms,
                changed_files: Some(changed_files),
                details: Some(details),
                detail_tag,
                tool_name,
                portal,
            }),
            CatalogEntry::Thought {
                id,
                completed_at,
                duration_ms,
                details,
                detail_tag,
                ..
            } => Some(CatalogDeltaOp::ThoughtPatch {
                entry_id: id,
                completed_at,
                duration_ms,
                details,
                detail_tag,
            }),
            CatalogEntry::LocalShell {
                id,
                exit_code,
                is_running,
                duration_ms,
                details,
                detail_tag,
                ..
            } => Some(CatalogDeltaOp::LocalShellPatch {
                entry_id: id,
                exit_code,
                is_running: Some(is_running),
                duration_ms,
                details,
                detail_tag,
            }),
            _ => None,
        }
    }

    /// Projects an internal [`SessionDelta`] into one or more strict `<= 256 KiB`
    /// [`CatalogSessionDelta`] frames, using `lookup_entry` to resolve live entry state for
    /// catalog patches (`tool_call_patch`, `thought_patch`, `local_shell_patch`).
    pub fn project_catalog_delta<F>(
        &mut self,
        delta: &SessionDelta,
        shell: &EnvelopeShell,
        mut lookup_entry: F,
    ) -> Vec<CatalogSessionDelta>
    where
        F: FnMut(&str) -> Option<(TranscriptEntry, u64)>,
    {
        let mut raw_ops: Vec<CatalogDeltaOp> = Vec::with_capacity(delta.ops.len());
        let sid = &delta.session_id;

        for op in &delta.ops {
            match op {
                TranscriptDeltaOp::EntryAppend { entry } => {
                    let seq = lookup_entry(entry_id(entry)).map(|(_, s)| s).unwrap_or(0);
                    let cat = self.project_entry(sid, entry, seq);
                    raw_ops.push(CatalogDeltaOp::EntryAppend { entry: cat });
                }
                TranscriptDeltaOp::EntryUpdate {
                    entry_id: eid,
                    entry,
                } => {
                    let seq = lookup_entry(eid).map(|(_, s)| s).unwrap_or(0);
                    let cat = self.project_entry(sid, entry, seq);
                    raw_ops.push(CatalogDeltaOp::EntryUpdate {
                        entry_id: eid.clone(),
                        entry: cat,
                    });
                }
                TranscriptDeltaOp::TextAppend {
                    entry_id: eid,
                    field,
                    delta: chunk,
                    is_streaming,
                } => {
                    if let Some((live_entry, seq)) = lookup_entry(eid) {
                        match &live_entry {
                            TranscriptEntry::Thought { .. } => {
                                if let CatalogEntry::Thought {
                                    completed_at,
                                    duration_ms,
                                    details,
                                    detail_tag,
                                    ..
                                } = self.project_entry(sid, &live_entry, seq)
                                {
                                    raw_ops.push(CatalogDeltaOp::ThoughtPatch {
                                        entry_id: eid.clone(),
                                        completed_at,
                                        duration_ms,
                                        details,
                                        detail_tag,
                                    });
                                }
                            }
                            TranscriptEntry::LocalShell { .. } => {
                                if let CatalogEntry::LocalShell {
                                    exit_code,
                                    is_running,
                                    duration_ms,
                                    details,
                                    detail_tag,
                                    ..
                                } = self.project_entry(sid, &live_entry, seq)
                                {
                                    raw_ops.push(CatalogDeltaOp::LocalShellPatch {
                                        entry_id: eid.clone(),
                                        exit_code,
                                        is_running: Some(is_running),
                                        duration_ms,
                                        details,
                                        detail_tag,
                                    });
                                }
                            }
                            _ => {
                                if field == "text" {
                                    raw_ops.push(CatalogDeltaOp::TextAppend {
                                        entry_id: eid.clone(),
                                        field: "text".to_string(),
                                        delta: chunk.clone(),
                                        is_streaming: *is_streaming,
                                    });
                                }
                            }
                        }
                    } else if field == "text" {
                        raw_ops.push(CatalogDeltaOp::TextAppend {
                            entry_id: eid.clone(),
                            field: "text".to_string(),
                            delta: chunk.clone(),
                            is_streaming: *is_streaming,
                        });
                    }
                }
                TranscriptDeltaOp::EntryFinalize {
                    entry_id: eid,
                    completed_at,
                    is_streaming,
                    exit_code,
                    duration_ms,
                    turn_usage,
                    turn_duration_ms,
                } => {
                    if let Some((live_entry, seq)) = lookup_entry(eid) {
                        match &live_entry {
                            TranscriptEntry::Thought { .. } => {
                                if let CatalogEntry::Thought {
                                    completed_at: comp,
                                    duration_ms: dur,
                                    details,
                                    detail_tag,
                                    ..
                                } = self.project_entry(sid, &live_entry, seq)
                                {
                                    raw_ops.push(CatalogDeltaOp::ThoughtPatch {
                                        entry_id: eid.clone(),
                                        completed_at: comp.or_else(|| completed_at.clone()),
                                        duration_ms: dur.or(*duration_ms),
                                        details,
                                        detail_tag,
                                    });
                                    continue;
                                }
                            }
                            TranscriptEntry::LocalShell { .. } => {
                                if let CatalogEntry::LocalShell {
                                    exit_code: ec,
                                    is_running,
                                    duration_ms: dur,
                                    details,
                                    detail_tag,
                                    ..
                                } = self.project_entry(sid, &live_entry, seq)
                                {
                                    raw_ops.push(CatalogDeltaOp::LocalShellPatch {
                                        entry_id: eid.clone(),
                                        exit_code: ec.or(*exit_code),
                                        is_running: Some(is_running),
                                        duration_ms: dur.or(*duration_ms),
                                        details,
                                        detail_tag,
                                    });
                                    continue;
                                }
                            }
                            _ => {}
                        }
                    }
                    raw_ops.push(CatalogDeltaOp::EntryFinalize {
                        entry_id: eid.clone(),
                        completed_at: completed_at.clone(),
                        is_streaming: Some(*is_streaming),
                        exit_code: *exit_code,
                        duration_ms: *duration_ms,
                        turn_usage: turn_usage.clone(),
                        turn_duration_ms: *turn_duration_ms,
                    });
                }
                TranscriptDeltaOp::ToolCallPatch {
                    entry_id: eid,
                    tool_call_id,
                    title,
                    kind,
                    status,
                    ..
                } => {
                    if let Some((live_entry, seq)) = lookup_entry(eid) {
                        if let CatalogEntry::ToolCall {
                            title: cur_title,
                            kind: cur_kind,
                            status: cur_status,
                            duration_ms,
                            changed_files,
                            details,
                            detail_tag,
                            tool_name,
                            portal,
                            ..
                        } = self.project_entry(sid, &live_entry, seq)
                        {
                            raw_ops.push(CatalogDeltaOp::ToolCallPatch {
                                entry_id: eid.clone(),
                                tool_call_id: tool_call_id.clone(),
                                title: Some(cur_title),
                                kind: Some(cur_kind),
                                status: Some(cur_status),
                                duration_ms,
                                changed_files: Some(changed_files),
                                details: Some(details),
                                detail_tag,
                                tool_name,
                                portal,
                            });
                            continue;
                        }
                    }
                    let fallback_tag = self.next_live_token();
                    raw_ops.push(CatalogDeltaOp::ToolCallPatch {
                        entry_id: eid.clone(),
                        tool_call_id: tool_call_id.clone(),
                        title: title.clone(),
                        kind: kind.as_deref().map(|k| ToolCallKind::from_raw(Some(k))),
                        status: *status,
                        duration_ms: None,
                        changed_files: None,
                        details: None,
                        detail_tag: fallback_tag,
                        tool_name: None,
                        portal: None,
                    });
                }
                TranscriptDeltaOp::PlanReplace { entries } => {
                    raw_ops.push(CatalogDeltaOp::PlanReplace {
                        entries: entries.clone(),
                    });
                }
                TranscriptDeltaOp::GoalUpdate { goal } => {
                    raw_ops.push(CatalogDeltaOp::GoalUpdate { goal: goal.clone() });
                }
                TranscriptDeltaOp::UsageUpdate { usage } => {
                    raw_ops.push(CatalogDeltaOp::UsageUpdate {
                        usage: usage.clone(),
                    });
                }
                TranscriptDeltaOp::ConfigOptionsReplace { config_options } => {
                    raw_ops.push(CatalogDeltaOp::ConfigOptionsReplace {
                        config_options: config_options.clone(),
                    });
                }
                TranscriptDeltaOp::CommandsReplace { commands } => {
                    raw_ops.push(CatalogDeltaOp::CommandsReplace {
                        commands: commands.clone(),
                    });
                }
                TranscriptDeltaOp::StatusUpdate {
                    status,
                    activity_state,
                    detail,
                    last_stop_reason,
                } => {
                    raw_ops.push(CatalogDeltaOp::StatusUpdate {
                        status: *status,
                        activity_state: *activity_state,
                        detail: detail.clone(),
                        last_stop_reason: *last_stop_reason,
                        error: None,
                        recovery_notice: None,
                    });
                }
                TranscriptDeltaOp::TitleUpdate { title } => {
                    raw_ops.push(CatalogDeltaOp::SessionMetaUpdate {
                        title: Some(title.clone()),
                        updated_at: None,
                        active_tier_label: None,
                        agent_id: None,
                        bypass_permissions: None,
                    });
                }
                TranscriptDeltaOp::QueueReplace {
                    queued_prompts,
                    is_paused,
                    pause_reason,
                } => {
                    raw_ops.push(CatalogDeltaOp::QueueReplace {
                        queued_prompts: queued_prompts.iter().map(project_queued_prompt).collect(),
                        is_paused: *is_paused,
                        pause_reason: pause_reason.clone(),
                    });
                }
                TranscriptDeltaOp::SteerStateUpdate {
                    phase,
                    buffered_prompts,
                } => {
                    raw_ops.push(CatalogDeltaOp::SteerStateUpdate {
                        phase: *phase,
                        buffered_prompts: buffered_prompts
                            .iter()
                            .map(project_queued_prompt)
                            .collect(),
                    });
                }
                TranscriptDeltaOp::BackgroundTasksReplace { tasks } => {
                    raw_ops.push(CatalogDeltaOp::BackgroundTasksReplace {
                        tasks: tasks.clone(),
                    });
                }
                TranscriptDeltaOp::MainlineReset {
                    anchor_entry_id,
                    previous_epoch,
                    mainline_epoch,
                    detached_entry_ids,
                    detached_branch_ids,
                    unlanded_branch_ids,
                } => {
                    raw_ops.push(CatalogDeltaOp::MainlineReset {
                        anchor_entry_id: anchor_entry_id.clone(),
                        previous_epoch: *previous_epoch,
                        mainline_epoch: *mainline_epoch,
                        detached_entry_ids: detached_entry_ids.clone(),
                        detached_branch_ids: detached_branch_ids.clone(),
                        unlanded_branch_ids: unlanded_branch_ids.clone(),
                    });
                }
                TranscriptDeltaOp::MainlineUndoReset {
                    restored_epoch,
                    mainline_epoch,
                    restored_entry_ids,
                    restored_branch_ids,
                } => {
                    raw_ops.push(CatalogDeltaOp::MainlineUndoReset {
                        restored_epoch: *restored_epoch,
                        mainline_epoch: *mainline_epoch,
                        restored_entry_ids: restored_entry_ids.clone(),
                        restored_branch_ids: restored_branch_ids.clone(),
                    });
                }
                TranscriptDeltaOp::SideBranchesReplace { side_branches } => {
                    raw_ops.push(CatalogDeltaOp::SideBranchesReplace {
                        side_branches: side_branches.clone(),
                    });
                }
                TranscriptDeltaOp::BranchHandlesReplace { branch_handles } => {
                    raw_ops.push(CatalogDeltaOp::BranchHandlesReplace {
                        branch_handles: branch_handles.clone(),
                    });
                }
                // Host-persistence-only affinity maps are not transmitted in catalog deltas.
                TranscriptDeltaOp::AffinitiesReplace { .. } => {}
            }
        }

        if raw_ops.is_empty() {
            return Vec::new();
        }

        // Expand any oversized single prose op (`EntryAppend` / `TextAppend`) into `<= 256 KiB` chunks.
        let mut expanded_ops: Vec<CatalogDeltaOp> = Vec::with_capacity(raw_ops.len());
        for op in raw_ops {
            expand_oversized_delta_op(delta, shell, op, &mut expanded_ops);
        }

        // Pack `expanded_ops` into one or more `<= 256 KiB` `CatalogSessionDelta` frames.
        let mut batches: Vec<CatalogSessionDelta> = Vec::new();
        let mut current: Vec<CatalogDeltaOp> = Vec::new();
        for op in expanded_ops {
            let mut trial = current.clone();
            trial.push(op.clone());
            let probe = CatalogSessionDelta {
                session_id: delta.session_id.clone(),
                seq: delta.seq,
                coalesce_window_ms: delta.coalesce_window_ms,
                ops: trial,
            };
            if shell.encoded_len(&probe) <= MAX_WIRE_PAGE_BYTES || current.is_empty() {
                current.push(op);
            } else {
                batches.push(CatalogSessionDelta {
                    session_id: delta.session_id.clone(),
                    seq: delta.seq,
                    coalesce_window_ms: delta.coalesce_window_ms,
                    ops: std::mem::take(&mut current),
                });
                current.push(op);
            }
        }
        if !current.is_empty() {
            batches.push(CatalogSessionDelta {
                session_id: delta.session_id.clone(),
                seq: delta.seq,
                coalesce_window_ms: delta.coalesce_window_ms,
                ops: current,
            });
        }
        batches
    }
}

/// Source object supplied to [`CatalogProjectionState::build_entry_detail_page`].
pub enum DetailSourceRef<'a> {
    /// Transcript entry (top-level or nested `landedTrace` item).
    Entry {
        /// Reference to the target [`TranscriptEntry`].
        entry: &'a TranscriptEntry,
        /// Top-level transcript entry ID.
        entry_id: &'a str,
        /// Nested `landedTrace` entry ID when targeting a landed trace item.
        trace_entry_id: Option<&'a str>,
    },
    /// Active pending approval targeted by `DetailTarget::Approval`.
    Approval(&'a ApprovalRequestedEvent),
}

/// Locates a binary image asset (`asset_id` such as `"img-0"`) inside a [`TranscriptEntry`]
/// (or nested `landedTrace` item) and computes its decoded byte size & SHA-256 ETag using
/// constant `64 KiB` RAM (`ADR 0007 §4.6`).
pub fn resolve_entry_asset(
    entry: &TranscriptEntry,
    asset_id: &str,
) -> Result<ResolvedEntryAsset, crate::hub::CatalogErrorCode> {
    let TranscriptEntry::ToolCall { content, .. } = entry else {
        return Err(crate::hub::CatalogErrorCode::AssetNotFound);
    };
    let mut img_idx = 0usize;
    for block in content {
        if let ToolCallContent::Content {
            content: ContentBlock::Image {
                data, mime_type, ..
            },
        } = block
        {
            let cur_id = format!("img-{img_idx}");
            img_idx += 1;
            if cur_id == asset_id {
                let (sha256, byte_size) = sha256_base64_hex_and_size(data)
                    .map_err(|_| crate::hub::CatalogErrorCode::InvalidPayload)?;
                return Ok(ResolvedEntryAsset {
                    asset_id: cur_id,
                    mime_type: sanitize_http_mime_type(mime_type),
                    base64_data: data.clone(),
                    byte_size,
                    sha256,
                });
            }
        }
    }
    Err(crate::hub::CatalogErrorCode::AssetNotFound)
}

// ============================================================================
// Internal Part Extraction, Deduplication, Portal Projection & UTF-8 Slicing
// ============================================================================

#[derive(Debug, Clone)]
enum RawDetailPart {
    ToolInput {
        encoding: DetailTextEncoding,
        data: String,
    },
    Terminal {
        terminal_id: String,
        command: Option<String>,
        exit_code: Option<i32>,
        output: String,
    },
    Diff {
        path: String,
        is_deleted: bool,
        added_lines: u32,
        removed_lines: u32,
        old_text: Option<String>,
        new_text: String,
    },
    ToolOutput {
        origin: ToolOutputOrigin,
        encoding: DetailTextEncoding,
        data: String,
    },
    Image {
        asset_id: String,
        mime_type: String,
        byte_size: u64,
        sha256: Option<String>,
        source: EntryAssetSource,
    },
    Thought {
        text: String,
    },
    ShellStdout {
        data: String,
    },
    ShellStderr {
        data: String,
    },
}

impl RawDetailPart {
    fn kind(&self) -> DetailKind {
        match self {
            Self::ToolInput { .. } => DetailKind::ToolInput,
            Self::Terminal { .. } => DetailKind::Terminal,
            Self::Diff { .. } => DetailKind::Diff,
            Self::ToolOutput { .. } => DetailKind::ToolOutput,
            Self::Image { .. } => DetailKind::Image,
            Self::Thought { .. } => DetailKind::Thought,
            Self::ShellStdout { .. } => DetailKind::ShellStdout,
            Self::ShellStderr { .. } => DetailKind::ShellStderr,
        }
    }

    fn kind_tag(&self) -> &'static str {
        match self {
            Self::ToolInput { .. } => "tool_input",
            Self::Terminal { .. } => "terminal",
            Self::Diff { .. } => "diff",
            Self::ToolOutput { .. } => "tool_output",
            Self::Image { .. } => "image",
            Self::Thought { .. } => "thought",
            Self::ShellStdout { .. } => "shell_stdout",
            Self::ShellStderr { .. } => "shell_stderr",
        }
    }

    fn is_sliceable(&self) -> bool {
        !matches!(self, Self::Image { .. })
    }

    /// Returns `false` when resuming mid-`oldText` on a `Diff` that also has non-empty `newText`,
    /// ensuring the remaining `oldText` slice is always emitted under `section: "old"` rather than
    /// bundled ambiguously into a `section: "new"` item (`Spear R2`).
    fn can_emit_single_remaining_item(&self, offset: usize) -> bool {
        match self {
            Self::Diff {
                old_text: Some(old),
                new_text,
                ..
            } => !(offset > 0 && offset < old.len() && !new_text.is_empty()),
            _ => true,
        }
    }

    fn summary_byte_size(&self) -> u64 {
        match self {
            Self::ToolInput { data, .. }
            | Self::ToolOutput { data, .. }
            | Self::ShellStdout { data }
            | Self::ShellStderr { data } => data.len() as u64,
            Self::Terminal { output, .. } => output.len() as u64,
            Self::Thought { text } => text.len() as u64,
            Self::Diff {
                old_text, new_text, ..
            } => (old_text.as_deref().map_or(0, str::len) + new_text.len()) as u64,
            Self::Image { byte_size, .. } => *byte_size,
        }
    }

    fn linear_byte_len(&self) -> usize {
        match self {
            Self::ToolInput { data, .. }
            | Self::ToolOutput { data, .. }
            | Self::ShellStdout { data }
            | Self::ShellStderr { data } => data.len(),
            Self::Terminal { output, .. } => output.len(),
            Self::Thought { text } => text.len(),
            Self::Diff {
                old_text, new_text, ..
            } => old_text.as_deref().map_or(0, str::len) + new_text.len(),
            Self::Image { .. } => 0,
        }
    }

    fn content_sha256(&self) -> String {
        let mut h = Sha256::new();
        h.update(self.kind_tag().as_bytes());
        h.update(b"\0");
        match self {
            Self::ToolInput { data, .. }
            | Self::ToolOutput { data, .. }
            | Self::ShellStdout { data }
            | Self::ShellStderr { data } => h.update(data.as_bytes()),
            Self::Terminal {
                terminal_id,
                command,
                exit_code,
                output,
            } => {
                h.update(terminal_id.as_bytes());
                h.update(b"\0");
                if let Some(c) = command {
                    h.update(c.as_bytes());
                }
                h.update(b"\0");
                if let Some(ec) = exit_code {
                    h.update(ec.to_string().as_bytes());
                }
                h.update(b"\0");
                h.update(output.as_bytes());
            }
            Self::Diff {
                path,
                old_text,
                new_text,
                ..
            } => {
                h.update(path.as_bytes());
                h.update(b"\0");
                if let Some(old) = old_text {
                    h.update(old.as_bytes());
                }
                h.update(b"\0");
                h.update(new_text.as_bytes());
            }
            Self::Thought { text } => h.update(text.as_bytes()),
            Self::Image {
                asset_id,
                mime_type,
                byte_size,
                sha256,
                ..
            } => {
                h.update(asset_id.as_bytes());
                h.update(b"\0");
                h.update(mime_type.as_bytes());
                h.update(b"\0");
                h.update(byte_size.to_string().as_bytes());
                h.update(b"\0");
                if let Some(s) = sha256 {
                    h.update(s.as_bytes());
                }
            }
        }
        h.finalize_hex()
    }

    fn prefix_sha256_matches(&self, prefix_len: usize, expected_full_sha: &str) -> bool {
        let mut h = Sha256::new();
        h.update(self.kind_tag().as_bytes());
        h.update(b"\0");
        match self {
            Self::ToolInput { data, .. }
            | Self::ToolOutput { data, .. }
            | Self::ShellStdout { data }
            | Self::ShellStderr { data } => {
                if prefix_len > data.len() {
                    return false;
                }
                h.update(&data.as_bytes()[..prefix_len]);
            }
            Self::Terminal {
                terminal_id,
                command,
                exit_code,
                output,
            } => {
                if prefix_len > output.len() {
                    return false;
                }
                h.update(terminal_id.as_bytes());
                h.update(b"\0");
                if let Some(c) = command {
                    h.update(c.as_bytes());
                }
                h.update(b"\0");
                if let Some(ec) = exit_code {
                    h.update(ec.to_string().as_bytes());
                }
                h.update(b"\0");
                h.update(&output.as_bytes()[..prefix_len]);
            }
            Self::Thought { text } => {
                if prefix_len > text.len() {
                    return false;
                }
                h.update(&text.as_bytes()[..prefix_len]);
            }
            // Diffs and images do not stream via byte-prefix append.
            Self::Diff { .. } | Self::Image { .. } => return false,
        }
        h.finalize_hex() == expected_full_sha
    }

    fn is_valid_offset(&self, offset: usize) -> bool {
        match self {
            Self::ToolInput { data, .. }
            | Self::ToolOutput { data, .. }
            | Self::ShellStdout { data }
            | Self::ShellStderr { data } => offset <= data.len() && data.is_char_boundary(offset),
            Self::Terminal { output, .. } => {
                offset <= output.len() && output.is_char_boundary(offset)
            }
            Self::Thought { text } => offset <= text.len() && text.is_char_boundary(offset),
            Self::Diff {
                old_text, new_text, ..
            } => {
                let old = old_text.as_deref().unwrap_or("");
                if offset <= old.len() {
                    old.is_char_boundary(offset)
                } else {
                    let rem = offset - old.len();
                    rem <= new_text.len() && new_text.is_char_boundary(rem)
                }
            }
            Self::Image { .. } => offset == 0,
        }
    }

    fn build_full_remaining_item(
        &self,
        part_index: u32,
        part_generation: &str,
        replaced: bool,
        offset: usize,
    ) -> DetailPageItem {
        match self {
            Self::ToolInput { encoding, data } => {
                let slice_str = &data[offset..];
                DetailPageItem::ToolInput {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    encoding: *encoding,
                    data: slice_str.to_string(),
                    slice: TextByteSlice {
                        offset_bytes: offset as u64,
                        length_bytes: slice_str.len() as u64,
                        total_bytes: data.len() as u64,
                        is_complete: true,
                    },
                }
            }
            Self::ToolOutput {
                origin,
                encoding,
                data,
            } => {
                let slice_str = &data[offset..];
                DetailPageItem::ToolOutput {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    origin: *origin,
                    encoding: *encoding,
                    data: slice_str.to_string(),
                    slice: TextByteSlice {
                        offset_bytes: offset as u64,
                        length_bytes: slice_str.len() as u64,
                        total_bytes: data.len() as u64,
                        is_complete: true,
                    },
                }
            }
            Self::Terminal {
                terminal_id,
                command,
                exit_code,
                output,
            } => {
                let slice_str = &output[offset..];
                DetailPageItem::Terminal {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    terminal_id: terminal_id.clone(),
                    command: command.clone(),
                    exit_code: *exit_code,
                    output: slice_str.to_string(),
                    slice: TextByteSlice {
                        offset_bytes: offset as u64,
                        length_bytes: slice_str.len() as u64,
                        total_bytes: output.len() as u64,
                        is_complete: true,
                    },
                }
            }
            Self::Diff {
                path,
                is_deleted,
                added_lines,
                removed_lines,
                old_text,
                new_text,
            } => {
                let old = old_text.as_deref().unwrap_or("");
                let total_old = old.len() as u64;
                let total_new = new_text.len() as u64;
                if offset == 0 {
                    DetailPageItem::Diff {
                        part_index,
                        part_generation: part_generation.to_string(),
                        replaced,
                        path: path.clone(),
                        is_deleted: *is_deleted,
                        added_lines: *added_lines,
                        removed_lines: *removed_lines,
                        old_text: old_text.clone(),
                        new_text: new_text.clone(),
                        slice: DiffTextSlice {
                            section: DiffTextSection::New,
                            offset_bytes: 0,
                            length_bytes: total_new,
                            total_old_bytes: total_old,
                            total_new_bytes: total_new,
                            is_complete: true,
                        },
                    }
                } else if offset < old.len() {
                    let old_rem = &old[offset..];
                    DetailPageItem::Diff {
                        part_index,
                        part_generation: part_generation.to_string(),
                        replaced,
                        path: path.clone(),
                        is_deleted: *is_deleted,
                        added_lines: *added_lines,
                        removed_lines: *removed_lines,
                        old_text: Some(old_rem.to_string()),
                        new_text: String::new(),
                        slice: DiffTextSlice {
                            section: DiffTextSection::Old,
                            offset_bytes: offset as u64,
                            length_bytes: old_rem.len() as u64,
                            total_old_bytes: total_old,
                            total_new_bytes: total_new,
                            is_complete: new_text.is_empty(),
                        },
                    }
                } else {
                    let new_off = offset - old.len();
                    let new_rem = &new_text[new_off..];
                    DetailPageItem::Diff {
                        part_index,
                        part_generation: part_generation.to_string(),
                        replaced,
                        path: path.clone(),
                        is_deleted: *is_deleted,
                        added_lines: *added_lines,
                        removed_lines: *removed_lines,
                        old_text: None,
                        new_text: new_rem.to_string(),
                        slice: DiffTextSlice {
                            section: DiffTextSection::New,
                            offset_bytes: new_off as u64,
                            length_bytes: new_rem.len() as u64,
                            total_old_bytes: total_old,
                            total_new_bytes: total_new,
                            is_complete: true,
                        },
                    }
                }
            }
            Self::Thought { text } => {
                let slice_str = &text[offset..];
                DetailPageItem::Thought {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    text: slice_str.to_string(),
                    slice: TextByteSlice {
                        offset_bytes: offset as u64,
                        length_bytes: slice_str.len() as u64,
                        total_bytes: text.len() as u64,
                        is_complete: true,
                    },
                }
            }
            Self::ShellStdout { data } => {
                let slice_str = &data[offset..];
                DetailPageItem::ShellStdout {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    data: slice_str.to_string(),
                    slice: TextByteSlice {
                        offset_bytes: offset as u64,
                        length_bytes: slice_str.len() as u64,
                        total_bytes: data.len() as u64,
                        is_complete: true,
                    },
                }
            }
            Self::ShellStderr { data } => {
                let slice_str = &data[offset..];
                DetailPageItem::ShellStderr {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    data: slice_str.to_string(),
                    slice: TextByteSlice {
                        offset_bytes: offset as u64,
                        length_bytes: slice_str.len() as u64,
                        total_bytes: data.len() as u64,
                        is_complete: true,
                    },
                }
            }
            Self::Image {
                asset_id,
                mime_type,
                byte_size,
                sha256,
                source,
            } => DetailPageItem::Image {
                part_index,
                part_generation: part_generation.to_string(),
                replaced,
                asset_id: asset_id.clone(),
                mime_type: mime_type.clone(),
                byte_size: *byte_size,
                width: None,
                height: None,
                sha256: sha256.clone(),
                source: source.clone(),
            },
        }
    }

    /// Binary-searches the largest UTF-8 scalar-boundary forward slice starting at `offset` that
    /// satisfies `fits(item, next_offset, is_part_done)`.
    fn slice_forward_fitting<F>(
        &self,
        part_index: u32,
        part_generation: &str,
        replaced: bool,
        offset: usize,
        fits: F,
    ) -> Option<(DetailPageItem, usize, bool)>
    where
        F: Fn(DetailPageItem, usize, bool) -> bool,
    {
        match self {
            Self::ToolInput { encoding, data } => {
                slice_text_part_forward(data, offset, &fits, |s, slice| DetailPageItem::ToolInput {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    encoding: *encoding,
                    data: s.to_string(),
                    slice,
                })
            }
            Self::ToolOutput {
                origin,
                encoding,
                data,
            } => slice_text_part_forward(data, offset, &fits, |s, slice| {
                DetailPageItem::ToolOutput {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    origin: *origin,
                    encoding: *encoding,
                    data: s.to_string(),
                    slice,
                }
            }),
            Self::Terminal {
                terminal_id,
                command,
                exit_code,
                output,
            } => slice_text_part_forward(output, offset, &fits, |s, slice| {
                DetailPageItem::Terminal {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    terminal_id: terminal_id.clone(),
                    command: command.clone(),
                    exit_code: *exit_code,
                    output: s.to_string(),
                    slice,
                }
            }),
            Self::Thought { text } => {
                slice_text_part_forward(text, offset, &fits, |s, slice| DetailPageItem::Thought {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    text: s.to_string(),
                    slice,
                })
            }
            Self::ShellStdout { data } => {
                slice_text_part_forward(data, offset, &fits, |s, slice| {
                    DetailPageItem::ShellStdout {
                        part_index,
                        part_generation: part_generation.to_string(),
                        replaced,
                        data: s.to_string(),
                        slice,
                    }
                })
            }
            Self::ShellStderr { data } => {
                slice_text_part_forward(data, offset, &fits, |s, slice| {
                    DetailPageItem::ShellStderr {
                        part_index,
                        part_generation: part_generation.to_string(),
                        replaced,
                        data: s.to_string(),
                        slice,
                    }
                })
            }
            Self::Diff {
                path,
                is_deleted,
                added_lines,
                removed_lines,
                old_text,
                new_text,
            } => {
                let old = old_text.as_deref().unwrap_or("");
                let total_old = old.len() as u64;
                let total_new = new_text.len() as u64;

                if offset < old.len() {
                    let (end_in_old, _) = binary_search_forward_end(old, offset, |end_idx, _| {
                        let s = &old[offset..end_idx];
                        let is_done = end_idx == old.len() && new_text.is_empty();
                        let item = DetailPageItem::Diff {
                            part_index,
                            part_generation: part_generation.to_string(),
                            replaced,
                            path: path.clone(),
                            is_deleted: *is_deleted,
                            added_lines: *added_lines,
                            removed_lines: *removed_lines,
                            old_text: Some(s.to_string()),
                            new_text: String::new(),
                            slice: DiffTextSlice {
                                section: DiffTextSection::Old,
                                offset_bytes: offset as u64,
                                length_bytes: s.len() as u64,
                                total_old_bytes: total_old,
                                total_new_bytes: total_new,
                                is_complete: is_done,
                            },
                        };
                        fits(item, end_idx, is_done)
                    })?;
                    let s = &old[offset..end_in_old];
                    let is_done = end_in_old == old.len() && new_text.is_empty();
                    Some((
                        DetailPageItem::Diff {
                            part_index,
                            part_generation: part_generation.to_string(),
                            replaced,
                            path: path.clone(),
                            is_deleted: *is_deleted,
                            added_lines: *added_lines,
                            removed_lines: *removed_lines,
                            old_text: Some(s.to_string()),
                            new_text: String::new(),
                            slice: DiffTextSlice {
                                section: DiffTextSection::Old,
                                offset_bytes: offset as u64,
                                length_bytes: s.len() as u64,
                                total_old_bytes: total_old,
                                total_new_bytes: total_new,
                                is_complete: is_done,
                            },
                        },
                        end_in_old,
                        is_done,
                    ))
                } else {
                    let new_off = offset - old.len();
                    let (end_in_new, is_done) =
                        binary_search_forward_end(new_text, new_off, |end_idx, done| {
                            let s = &new_text[new_off..end_idx];
                            let item = DetailPageItem::Diff {
                                part_index,
                                part_generation: part_generation.to_string(),
                                replaced,
                                path: path.clone(),
                                is_deleted: *is_deleted,
                                added_lines: *added_lines,
                                removed_lines: *removed_lines,
                                old_text: None,
                                new_text: s.to_string(),
                                slice: DiffTextSlice {
                                    section: DiffTextSection::New,
                                    offset_bytes: new_off as u64,
                                    length_bytes: s.len() as u64,
                                    total_old_bytes: total_old,
                                    total_new_bytes: total_new,
                                    is_complete: done,
                                },
                            };
                            fits(item, old.len() + end_idx, done)
                        })?;
                    let s = &new_text[new_off..end_in_new];
                    Some((
                        DetailPageItem::Diff {
                            part_index,
                            part_generation: part_generation.to_string(),
                            replaced,
                            path: path.clone(),
                            is_deleted: *is_deleted,
                            added_lines: *added_lines,
                            removed_lines: *removed_lines,
                            old_text: None,
                            new_text: s.to_string(),
                            slice: DiffTextSlice {
                                section: DiffTextSection::New,
                                offset_bytes: new_off as u64,
                                length_bytes: s.len() as u64,
                                total_old_bytes: total_old,
                                total_new_bytes: total_new,
                                is_complete: is_done,
                            },
                        },
                        old.len() + end_in_new,
                        is_done,
                    ))
                }
            }
            Self::Image { .. } => None,
        }
    }
}

/// Deterministic extraction order (`ADR 0007 §4.5`):
/// `tool_input` -> `terminal` -> `diff` -> `tool_output` -> `image`.
fn extract_tool_call_parts(
    session_id: &str,
    entry_id: &str,
    trace_entry_id: Option<&str>,
    raw_input: Option<&Value>,
    raw_output: Option<&Value>,
    content: &[ToolCallContent],
) -> Vec<RawDetailPart> {
    let mut parts = Vec::new();

    // 1. `tool_input`
    if let Some(val) = raw_input.filter(|v| !v.is_null()) {
        let (encoding, data) = encode_detail_value(val);
        if !data.is_empty() {
            parts.push(RawDetailPart::ToolInput { encoding, data });
        }
    }

    // Pre-scan images in `content[]` to build exact-match base64 -> assetId dedup map (`ADR 0007 §2.1`).
    let mut exact_image_refs: HashMap<&str, String> = HashMap::new();
    let mut image_parts: Vec<RawDetailPart> = Vec::new();
    let mut terminal_parts: Vec<RawDetailPart> = Vec::new();
    let mut diff_parts: Vec<RawDetailPart> = Vec::new();
    let mut content_text_outputs: Vec<RawDetailPart> = Vec::new();

    let mut img_idx = 0usize;
    for block in content {
        match block {
            ToolCallContent::Terminal {
                terminal_id,
                command,
                output,
                exit_code,
            } => {
                terminal_parts.push(RawDetailPart::Terminal {
                    terminal_id: terminal_id.clone(),
                    command: command.clone(),
                    exit_code: *exit_code,
                    output: output.clone().unwrap_or_default(),
                });
            }
            ToolCallContent::Diff {
                path,
                old_text,
                new_text,
            } => {
                let (added_lines, removed_lines) = count_diff_lines(old_text.as_deref(), new_text);
                let is_deleted = old_text.is_some() && new_text.is_empty();
                diff_parts.push(RawDetailPart::Diff {
                    path: path.clone(),
                    is_deleted,
                    added_lines,
                    removed_lines,
                    old_text: old_text.clone(),
                    new_text: new_text.clone(),
                });
            }
            ToolCallContent::Content { content: cb } => match cb {
                ContentBlock::Image {
                    data, mime_type, ..
                } => {
                    let asset_id = format!("img-{img_idx}");
                    img_idx += 1;
                    if !data.is_empty() {
                        exact_image_refs
                            .entry(data.as_str())
                            .or_insert_with(|| asset_id.clone());
                    }
                    let (sha256, byte_size) = match sha256_base64_hex_and_size(data) {
                        Ok((hex, sz)) => (Some(hex), sz),
                        Err(_) => (None, base64_decoded_byte_size(data).unwrap_or(0)),
                    };
                    image_parts.push(RawDetailPart::Image {
                        asset_id: asset_id.clone(),
                        mime_type: if mime_type.trim().is_empty() {
                            "application/octet-stream".to_string()
                        } else {
                            mime_type.clone()
                        },
                        byte_size,
                        sha256,
                        source: EntryAssetSource::new(
                            session_id,
                            entry_id,
                            trace_entry_id.map(str::to_string),
                            asset_id,
                        ),
                    });
                }
                ContentBlock::Text { text } => {
                    if !text.is_empty() {
                        content_text_outputs.push(RawDetailPart::ToolOutput {
                            origin: ToolOutputOrigin::ContentText,
                            encoding: DetailTextEncoding::Text,
                            data: text.clone(),
                        });
                    }
                }
                ContentBlock::Resource { resource } => {
                    if let Some(ref text) = resource.text {
                        if !text.is_empty() {
                            content_text_outputs.push(RawDetailPart::ToolOutput {
                                origin: ToolOutputOrigin::ContentText,
                                encoding: DetailTextEncoding::Text,
                                data: text.clone(),
                            });
                        }
                    }
                }
                ContentBlock::ResourceLink { uri, name, .. } => {
                    let summary = format!("{name} ({uri})");
                    content_text_outputs.push(RawDetailPart::ToolOutput {
                        origin: ToolOutputOrigin::ContentText,
                        encoding: DetailTextEncoding::Text,
                        data: summary,
                    });
                }
            },
        }
    }

    // 2. `terminal`
    parts.extend(terminal_parts);
    // 3. `diff`
    parts.extend(diff_parts);
    // 4. `tool_output` (text content blocks + exact-match deduplicated `rawOutput`)
    parts.extend(content_text_outputs);
    if let Some(val) = raw_output.filter(|v| !v.is_null()) {
        let deduped = if exact_image_refs.is_empty() {
            val.clone()
        } else {
            dedup_raw_output_exact_images(val, &exact_image_refs)
        };
        let (encoding, data) = encode_detail_value(&deduped);
        if !data.is_empty() {
            parts.push(RawDetailPart::ToolOutput {
                origin: ToolOutputOrigin::RawOutput,
                encoding,
                data,
            });
        }
    }
    // 5. `image`
    parts.extend(image_parts);

    parts
}

fn extract_thought_parts(text: &str) -> Vec<RawDetailPart> {
    if text.is_empty() {
        Vec::new()
    } else {
        vec![RawDetailPart::Thought {
            text: text.to_string(),
        }]
    }
}

fn extract_local_shell_parts(stdout: &str, stderr: &str) -> Vec<RawDetailPart> {
    let mut parts = Vec::new();
    if !stdout.is_empty() {
        parts.push(RawDetailPart::ShellStdout {
            data: stdout.to_string(),
        });
    }
    if !stderr.is_empty() {
        parts.push(RawDetailPart::ShellStderr {
            data: stderr.to_string(),
        });
    }
    parts
}

fn extract_approval_parts(
    session_id: &str,
    approval: &ApprovalRequestedEvent,
) -> Vec<RawDetailPart> {
    match approval.kind {
        ApprovalKind::Permission => approval
            .permission
            .as_ref()
            .map(|p| extract_permission_parts(session_id, &approval.approval_id, p))
            .unwrap_or_default(),
        ApprovalKind::Question | ApprovalKind::CrossSessionDispatch => Vec::new(),
    }
}

fn sanitize_http_mime_type(raw: &str) -> String {
    let trimmed = raw.trim();
    if !trimmed.is_empty()
        && trimmed.len() <= 128
        && !trimmed
            .bytes()
            .any(|b| b < 0x20 || b == 0x7f || b == b'\r' || b == b'\n')
        && trimmed.contains('/')
    {
        trimmed.to_string()
    } else {
        "application/octet-stream".to_string()
    }
}

fn slice_text_part_forward<F, B>(
    text: &str,
    offset: usize,
    fits: &F,
    build: B,
) -> Option<(DetailPageItem, usize, bool)>
where
    F: Fn(DetailPageItem, usize, bool) -> bool,
    B: Fn(&str, TextByteSlice) -> DetailPageItem,
{
    let (end, done) = binary_search_forward_end(text, offset, |end_idx, is_done| {
        let s = &text[offset..end_idx];
        let slice = TextByteSlice {
            offset_bytes: offset as u64,
            length_bytes: s.len() as u64,
            total_bytes: text.len() as u64,
            is_complete: is_done,
        };
        fits(build(s, slice), end_idx, is_done)
    })?;
    let s = &text[offset..end];
    let slice = TextByteSlice {
        offset_bytes: offset as u64,
        length_bytes: s.len() as u64,
        total_bytes: text.len() as u64,
        is_complete: done,
    };
    Some((build(s, slice), end, done))
}

fn pack_detail_parts_into_budget<F>(
    parts: &[(RawDetailPart, String)],
    start_part_idx: usize,
    start_offset: usize,
    mut first_item_replaced: bool,
    fail_on_empty_overflow: bool,
    fits_page: F,
) -> Result<(Vec<DetailPageItem>, Option<DetailPageCursor>), crate::hub::CatalogErrorCode>
where
    F: Fn(Vec<DetailPageItem>, Option<DetailPageCursor>) -> bool,
{
    let mut items: Vec<DetailPageItem> = Vec::new();
    let mut next_cursor: Option<DetailPageCursor> = None;
    let mut cur_part_idx = start_part_idx;
    let mut cur_offset = start_offset;

    while cur_part_idx < parts.len() {
        let (ref part, ref gen_token) = parts[cur_part_idx];
        let replaced = first_item_replaced;
        first_item_replaced = false;

        let total_part_bytes = part.linear_byte_len();
        if cur_offset == total_part_bytes && cur_part_idx + 1 < parts.len() && items.is_empty() {
            cur_part_idx += 1;
            cur_offset = 0;
            continue;
        }

        let part_index_u32 = cur_part_idx as u32;
        let next_after_part = if cur_part_idx + 1 < parts.len() {
            Some(DetailPageCursor {
                part_index: (cur_part_idx + 1) as u32,
                part_generation: parts[cur_part_idx + 1].1.clone(),
                byte_offset: 0,
            })
        } else {
            None
        };

        if part.can_emit_single_remaining_item(cur_offset) {
            let full_item =
                part.build_full_remaining_item(part_index_u32, gen_token, replaced, cur_offset);
            let mut trial_items = items.clone();
            trial_items.push(full_item.clone());
            if fits_page(trial_items, next_after_part.clone()) {
                items.push(full_item);
                cur_part_idx += 1;
                cur_offset = 0;
                next_cursor = next_after_part;
                continue;
            }
        }

        if !items.is_empty() && !part.is_sliceable() {
            next_cursor = Some(DetailPageCursor {
                part_index: part_index_u32,
                part_generation: gen_token.clone(),
                byte_offset: cur_offset as u64,
            });
            break;
        }

        if part.is_sliceable() {
            if let Some((sliced_item, new_offset, part_done)) = part.slice_forward_fitting(
                part_index_u32,
                gen_token,
                replaced,
                cur_offset,
                |cand_item, cand_offset, done| {
                    let cand_next = if !done {
                        Some(DetailPageCursor {
                            part_index: part_index_u32,
                            part_generation: gen_token.clone(),
                            byte_offset: cand_offset as u64,
                        })
                    } else if cur_part_idx + 1 < parts.len() {
                        Some(DetailPageCursor {
                            part_index: (cur_part_idx + 1) as u32,
                            part_generation: parts[cur_part_idx + 1].1.clone(),
                            byte_offset: 0,
                        })
                    } else {
                        None
                    };
                    let mut cand_items = items.clone();
                    cand_items.push(cand_item);
                    fits_page(cand_items, cand_next)
                },
            ) {
                items.push(sliced_item);
                if !part_done {
                    next_cursor = Some(DetailPageCursor {
                        part_index: part_index_u32,
                        part_generation: gen_token.clone(),
                        byte_offset: new_offset as u64,
                    });
                    break;
                }
                cur_part_idx += 1;
                cur_offset = 0;
                next_cursor = next_after_part;
                continue;
            }
        }

        if !items.is_empty() || !fail_on_empty_overflow {
            next_cursor = Some(DetailPageCursor {
                part_index: part_index_u32,
                part_generation: gen_token.clone(),
                byte_offset: cur_offset as u64,
            });
            break;
        }
        return Err(crate::hub::CatalogErrorCode::PayloadTooLarge);
    }

    Ok((items, next_cursor))
}

fn extract_permission_parts(
    session_id: &str,
    approval_id: &str,
    perm: &PendingPermissionPayload,
) -> Vec<RawDetailPart> {
    let tc = &perm.tool_call;
    let raw_input = tc.get("rawInput");
    let raw_output = tc.get("rawOutput");
    let content: Vec<ToolCallContent> = tc
        .get("content")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| serde_json::from_value::<ToolCallContent>(item.clone()).ok())
                .collect()
        })
        .unwrap_or_default();

    let mut parts = extract_tool_call_parts(
        session_id,
        approval_id,
        None,
        raw_input,
        raw_output,
        &content,
    );
    if parts.is_empty() && !tc.is_null() {
        let (encoding, data) = encode_detail_value(tc);
        if !data.is_empty() && data != "{}" {
            parts.push(RawDetailPart::ToolInput { encoding, data });
        }
    }
    parts
}

fn extract_permission_changed_files(perm: &PendingPermissionPayload) -> Vec<ToolFileChangeSummary> {
    let content: Vec<ToolCallContent> = perm
        .tool_call
        .get("content")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| serde_json::from_value::<ToolCallContent>(item.clone()).ok())
                .collect()
        })
        .unwrap_or_default();
    extract_changed_files(&content)
}

/// Replaces any `Value::String(s)` inside `raw_output` that byte-matches an extracted
/// `ContentBlock::Image.data` with `{"$polyglotAssetRef": "<assetId>"}` (`ADR 0007 §2.1`).
/// Strictly exact byte equality — zero heuristic sniffing.
pub fn dedup_raw_output_exact_images(value: &Value, exact_map: &HashMap<&str, String>) -> Value {
    match value {
        Value::String(s) => {
            if let Some(asset_id) = exact_map.get(s.as_str()) {
                json!({ "$polyglotAssetRef": asset_id })
            } else {
                Value::String(s.clone())
            }
        }
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| dedup_raw_output_exact_images(item, exact_map))
                .collect(),
        ),
        Value::Object(map) => {
            let mut out = Map::with_capacity(map.len());
            for (k, v) in map {
                out.insert(k.clone(), dedup_raw_output_exact_images(v, exact_map));
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

fn encode_detail_value(val: &Value) -> (DetailTextEncoding, String) {
    match val {
        Value::String(s) => (DetailTextEncoding::Text, s.clone()),
        other => (
            DetailTextEncoding::Json,
            serde_json::to_string(other).unwrap_or_default(),
        ),
    }
}

fn summarize_parts(parts: &[RawDetailPart]) -> Vec<DetailPartSummary> {
    let mut order: Vec<DetailKind> = Vec::new();
    let mut totals: HashMap<DetailKind, (u64, u32)> = HashMap::new();
    for p in parts {
        let k = p.kind();
        if !totals.contains_key(&k) {
            order.push(k);
        }
        let entry = totals.entry(k).or_insert((0, 0));
        entry.0 = entry.0.saturating_add(p.summary_byte_size());
        entry.1 = entry.1.saturating_add(1);
    }
    order
        .into_iter()
        .map(|kind| {
            let (byte_size, count) = totals[&kind];
            DetailPartSummary {
                kind,
                byte_size,
                count,
            }
        })
        .collect()
}

fn extract_changed_files(content: &[ToolCallContent]) -> Vec<ToolFileChangeSummary> {
    let mut out = Vec::new();
    for block in content {
        if let ToolCallContent::Diff {
            path,
            old_text,
            new_text,
        } = block
        {
            let (added_lines, removed_lines) = count_diff_lines(old_text.as_deref(), new_text);
            let is_deleted = old_text.is_some() && new_text.is_empty();
            out.push(ToolFileChangeSummary {
                path: path.clone(),
                added_lines,
                removed_lines,
                is_deleted,
            });
        }
    }
    out
}

fn aggregate_touched_files(entries: &[TranscriptEntry]) -> Vec<ToolFileChangeSummary> {
    let mut by_path: BTreeMap<String, ToolFileChangeSummary> = BTreeMap::new();
    for entry in entries {
        if let TranscriptEntry::ToolCall { content, .. } = entry {
            for change in extract_changed_files(content) {
                let agg =
                    by_path
                        .entry(change.path.clone())
                        .or_insert_with(|| ToolFileChangeSummary {
                            path: change.path.clone(),
                            added_lines: 0,
                            removed_lines: 0,
                            is_deleted: false,
                        });
                agg.added_lines = agg.added_lines.saturating_add(change.added_lines);
                agg.removed_lines = agg.removed_lines.saturating_add(change.removed_lines);
                agg.is_deleted = change.is_deleted;
            }
        }
    }
    by_path.into_values().collect()
}

fn count_diff_lines(old_text: Option<&str>, new_text: &str) -> (u32, u32) {
    let old_lines: Vec<&str> = old_text.map(|s| s.lines().collect()).unwrap_or_default();
    let new_lines: Vec<&str> = new_text.lines().collect();
    if old_lines.is_empty() {
        return (new_lines.len() as u32, 0);
    }
    if new_lines.is_empty() {
        return (0, old_lines.len() as u32);
    }
    // Strip common prefix and suffix for O(N) accurate added/removed line estimation.
    let mut prefix = 0usize;
    while prefix < old_lines.len()
        && prefix < new_lines.len()
        && old_lines[prefix] == new_lines[prefix]
    {
        prefix += 1;
    }
    let mut old_end = old_lines.len();
    let mut new_end = new_lines.len();
    while old_end > prefix && new_end > prefix && old_lines[old_end - 1] == new_lines[new_end - 1] {
        old_end -= 1;
        new_end -= 1;
    }
    let mut old_counts: HashMap<&str, usize> = HashMap::new();
    for line in &old_lines[prefix..old_end] {
        *old_counts.entry(*line).or_insert(0) += 1;
    }
    let mut added = 0u32;
    for line in &new_lines[prefix..new_end] {
        if let Some(cnt) = old_counts.get_mut(*line) {
            if *cnt > 0 {
                *cnt -= 1;
                continue;
            }
        }
        added = added.saturating_add(1);
    }
    let removed: u32 = old_counts.values().map(|&c| c as u32).sum();
    (added, removed)
}

fn project_queued_prompt(rec: &QueuedPromptRecord) -> CatalogQueuedPromptItem {
    let created_at_ms = rec.created_at_ms.unwrap_or_else(|| {
        rec.created_at
            .as_deref()
            .and_then(|ts| chrono::DateTime::parse_from_rfc3339(ts).ok())
            .and_then(|dt| u64::try_from(dt.timestamp_millis()).ok())
            .unwrap_or(0)
    });
    CatalogQueuedPromptItem {
        id: rec.id.clone(),
        text: rec.text.clone(),
        attachments: rec.attachments.clone(),
        workflow_mode_name: rec.workflow_mode_name.clone(),
        source_session_id: rec.source_session_id.clone(),
        source_session_title: rec.source_session_title.clone(),
        delegation_chain: rec.delegation_chain.clone(),
        config_overrides: rec.config_overrides.clone(),
        restore_config_after_turn: rec.restore_config_after_turn.clone(),
        sender_device_name: rec.sender_device_name.clone(),
        created_at: rec.created_at.clone(),
        created_at_ms,
        is_child_completion_notification: rec.is_child_completion_notification,
    }
}

fn compute_duration_ms(started_at: &str, completed_at: Option<&str>) -> Option<u64> {
    let end = completed_at?;
    let start_dt = chrono::DateTime::parse_from_rfc3339(started_at).ok()?;
    let end_dt = chrono::DateTime::parse_from_rfc3339(end).ok()?;
    let diff = end_dt.signed_duration_since(start_dt).num_milliseconds();
    u64::try_from(diff.max(0)).ok()
}

/// Extracts canonical tool name from Polyglot's first-party MCP contract (`call_mcp_tool`
/// wrapper `ToolName`, MCP `tools/call` `name`, or exact canonical `polyglot_*` tool title).
fn extract_canonical_tool_name(raw_input: Option<&Value>, title: &str) -> Option<String> {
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
fn project_session_portal(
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

fn entry_id(entry: &TranscriptEntry) -> &str {
    match entry {
        TranscriptEntry::UserPrompt { id, .. }
        | TranscriptEntry::LocalShell { id, .. }
        | TranscriptEntry::ProviderHandoff { id, .. }
        | TranscriptEntry::Thought { id, .. }
        | TranscriptEntry::AssistantMessage { id, .. }
        | TranscriptEntry::ToolCall { id, .. }
        | TranscriptEntry::Compaction { id, .. }
        | TranscriptEntry::ChildCompletion { id, .. } => id,
    }
}

fn entry_sliceable_prose(entry: &TranscriptEntry) -> Option<&str> {
    match entry {
        TranscriptEntry::UserPrompt { text, .. }
        | TranscriptEntry::AssistantMessage { text, .. } => Some(text.as_str()),
        TranscriptEntry::Compaction { summary, .. }
        | TranscriptEntry::ChildCompletion { summary, .. } => summary.as_deref(),
        _ => None,
    }
}

fn catalog_entry_prose_len(entry: &CatalogEntry) -> Option<usize> {
    match entry {
        CatalogEntry::UserPrompt { text, .. } | CatalogEntry::AssistantMessage { text, .. } => {
            Some(text.len())
        }
        CatalogEntry::Compaction { summary, .. }
        | CatalogEntry::ChildCompletion { summary, .. } => summary.as_deref().map(str::len),
        _ => None,
    }
}

/// Slices an oversized catalog prose entry backward ending at `end_byte` on a valid UTF-8 scalar
/// boundary so the full outer envelope fits `<= MAX_WIRE_PAGE_BYTES`.
fn slice_catalog_entry_backward<F>(
    entry: &CatalogEntry,
    end_byte: usize,
    fits: F,
) -> Result<(CatalogEntry, Option<CatalogPageCursor>), crate::hub::CatalogErrorCode>
where
    F: Fn(CatalogEntry, Option<CatalogPageCursor>) -> bool,
{
    let seq = entry.seq();
    let full_text = match entry {
        CatalogEntry::UserPrompt { text, .. } | CatalogEntry::AssistantMessage { text, .. } => {
            text.as_str()
        }
        CatalogEntry::Compaction {
            summary: Some(s), ..
        }
        | CatalogEntry::ChildCompletion {
            summary: Some(s), ..
        } => s.as_str(),
        _ => return Err(crate::hub::CatalogErrorCode::PayloadTooLarge),
    };

    let build_with_start = |start_byte: usize| -> (CatalogEntry, Option<CatalogPageCursor>) {
        let chunk = &full_text[start_byte..end_byte];
        let slice = TextByteSlice {
            offset_bytes: start_byte as u64,
            length_bytes: chunk.len() as u64,
            total_bytes: full_text.len() as u64,
            is_complete: start_byte == 0 && end_byte == full_text.len(),
        };
        let next_cursor = if start_byte > 0 {
            Some(CatalogPageCursor {
                entry_seq: seq,
                text_end_byte: Some(start_byte as u64),
            })
        } else if seq > 0 {
            Some(CatalogPageCursor {
                entry_seq: seq,
                text_end_byte: None,
            })
        } else {
            None
        };
        let mut cloned = entry.clone();
        match &mut cloned {
            CatalogEntry::UserPrompt {
                text, text_slice, ..
            }
            | CatalogEntry::AssistantMessage {
                text, text_slice, ..
            } => {
                *text = chunk.to_string();
                *text_slice = slice;
            }
            CatalogEntry::Compaction {
                summary,
                summary_slice,
                ..
            }
            | CatalogEntry::ChildCompletion {
                summary,
                summary_slice,
                ..
            } => {
                *summary = Some(chunk.to_string());
                *summary_slice = Some(slice);
            }
            _ => {}
        }
        (cloned, next_cursor)
    };

    // Binary search the smallest valid UTF-8 `start_byte < end_byte` that fits within budget.
    let mut lo = 0usize;
    let mut hi = end_byte;
    let mut best: Option<usize> = None;

    // Fast path: check if entire `[0..end_byte)` already fits.
    {
        let (cand, next_cur) = build_with_start(0);
        if fits(cand, next_cur) {
            best = Some(0);
        }
    }

    if best.is_none() {
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let aligned = align_char_boundary_up(full_text, mid, end_byte);
            if aligned >= end_byte {
                break;
            }
            let (cand, next_cur) = build_with_start(aligned);
            if fits(cand, next_cur) {
                best = Some(aligned);
                hi = mid;
            } else {
                lo = aligned.saturating_add(1);
            }
        }
    }

    let start_byte = best.ok_or(crate::hub::CatalogErrorCode::PayloadTooLarge)?;
    Ok(build_with_start(start_byte))
}

/// Expands a single oversized prose `EntryAppend`, `EntryUpdate`, or `TextAppend` op into `<= 256 KiB` ops.
fn expand_oversized_delta_op(
    delta: &SessionDelta,
    shell: &EnvelopeShell,
    op: CatalogDeltaOp,
    out: &mut Vec<CatalogDeltaOp>,
) {
    let fits_single = |cand_op: &CatalogDeltaOp| -> bool {
        let probe = CatalogSessionDelta {
            session_id: delta.session_id.clone(),
            seq: delta.seq,
            coalesce_window_ms: delta.coalesce_window_ms,
            ops: vec![cand_op.clone()],
        };
        shell.encoded_len(&probe) <= MAX_WIRE_PAGE_BYTES
    };

    if fits_single(&op) {
        out.push(op);
        return;
    }

    let split_entry_prose = |mut entry: CatalogEntry,
                             wrap: &dyn Fn(CatalogEntry) -> CatalogDeltaOp,
                             out: &mut Vec<CatalogDeltaOp>| {
        let (full_text, field_name): (String, &'static str) = match &entry {
            CatalogEntry::UserPrompt { text, .. } | CatalogEntry::AssistantMessage { text, .. } => {
                (text.clone(), "text")
            }
            CatalogEntry::Compaction {
                summary: Some(s), ..
            }
            | CatalogEntry::ChildCompletion {
                summary: Some(s), ..
            } => (s.clone(), "summary"),
            _ => {
                out.push(wrap(entry));
                return;
            }
        };
        let eid = entry.id().to_string();
        let is_streaming = match &entry {
            CatalogEntry::AssistantMessage { is_streaming, .. } => Some(*is_streaming),
            _ => None,
        };
        let set_head = |e: &mut CatalogEntry, head: &str, total_bytes: u64, is_complete: bool| {
            let head_slice = TextByteSlice {
                offset_bytes: 0,
                length_bytes: head.len() as u64,
                total_bytes,
                is_complete,
            };
            match e {
                CatalogEntry::UserPrompt {
                    text, text_slice, ..
                }
                | CatalogEntry::AssistantMessage {
                    text, text_slice, ..
                } => {
                    *text = head.to_string();
                    *text_slice = head_slice;
                }
                CatalogEntry::Compaction {
                    summary,
                    summary_slice,
                    ..
                }
                | CatalogEntry::ChildCompletion {
                    summary,
                    summary_slice,
                    ..
                } => {
                    *summary = Some(head.to_string());
                    *summary_slice = Some(head_slice);
                }
                _ => {}
            }
        };

        let supports_text_append = field_name == "text";
        if let Some((first_end, _)) = binary_search_forward_end(&full_text, 0, |end_idx, _| {
            let mut probe_entry = entry.clone();
            let head = &full_text[..end_idx];
            let total = if supports_text_append {
                head.len() as u64
            } else {
                full_text.len() as u64
            };
            set_head(&mut probe_entry, head, total, supports_text_append);
            fits_single(&wrap(probe_entry))
        }) {
            let head = &full_text[..first_end];
            let total = if supports_text_append {
                head.len() as u64
            } else {
                full_text.len() as u64
            };
            set_head(&mut entry, head, total, supports_text_append);
            out.push(wrap(entry));
            if supports_text_append {
                let mut off = first_end;
                while off < full_text.len() {
                    let Some((next_end, _)) =
                        binary_search_forward_end(&full_text, off, |end_idx, _| {
                            fits_single(&CatalogDeltaOp::TextAppend {
                                entry_id: eid.clone(),
                                field: "text".to_string(),
                                delta: full_text[off..end_idx].to_string(),
                                is_streaming,
                            })
                        })
                    else {
                        break;
                    };
                    out.push(CatalogDeltaOp::TextAppend {
                        entry_id: eid.clone(),
                        field: "text".to_string(),
                        delta: full_text[off..next_end].to_string(),
                        is_streaming,
                    });
                    off = next_end;
                }
            }
        } else {
            out.push(wrap(entry));
        }
    };

    match op {
        CatalogDeltaOp::EntryAppend { entry } => {
            split_entry_prose(entry, &|e| CatalogDeltaOp::EntryAppend { entry: e }, out);
        }
        CatalogDeltaOp::EntryUpdate { entry_id, entry } => {
            split_entry_prose(
                entry,
                &|e| CatalogDeltaOp::EntryUpdate {
                    entry_id: entry_id.clone(),
                    entry: e,
                },
                out,
            );
        }
        CatalogDeltaOp::TextAppend {
            entry_id,
            field,
            delta: full_chunk,
            is_streaming,
        } => {
            let mut off = 0usize;
            while off < full_chunk.len() {
                let Some((next_end, _)) =
                    binary_search_forward_end(&full_chunk, off, |end_idx, _| {
                        fits_single(&CatalogDeltaOp::TextAppend {
                            entry_id: entry_id.clone(),
                            field: field.clone(),
                            delta: full_chunk[off..end_idx].to_string(),
                            is_streaming,
                        })
                    })
                else {
                    break;
                };
                out.push(CatalogDeltaOp::TextAppend {
                    entry_id: entry_id.clone(),
                    field: field.clone(),
                    delta: full_chunk[off..next_end].to_string(),
                    is_streaming,
                });
                off = next_end;
            }
        }
        other => out.push(other),
    }
}

/// Binary-searches the largest valid UTF-8 `end > start` in `text` for which `fits(end, end == text.len())` holds.
fn binary_search_forward_end<F>(text: &str, start: usize, fits: F) -> Option<(usize, bool)>
where
    F: Fn(usize, bool) -> bool,
{
    if start >= text.len() {
        return fits(start, true).then_some((start, true));
    }
    let mut lo = start;
    let mut hi = text.len();
    let mut best: Option<usize> = None;

    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        let aligned = align_char_boundary_down(text, mid, lo);
        if aligned <= lo {
            // `mid` fell inside the UTF-8 scalar immediately following `lo`.
            // Probe that single scalar; if it fits, advance `lo`, otherwise we found the exact maximum.
            let next_char = text[lo..]
                .chars()
                .next()
                .map(|c| lo + c.len_utf8())
                .unwrap_or(text.len());
            if next_char <= hi && fits(next_char, next_char == text.len()) {
                best = Some(next_char);
                lo = next_char;
                continue;
            }
            break;
        }
        if fits(aligned, aligned == text.len()) {
            best = Some(aligned);
            lo = aligned;
        } else {
            hi = aligned.saturating_sub(1);
        }
    }

    best.map(|end| (end, end == text.len()))
}

fn align_char_boundary_down(s: &str, mut idx: usize, floor: usize) -> usize {
    idx = idx.min(s.len());
    while idx > floor && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

fn align_char_boundary_up(s: &str, mut idx: usize, ceil: usize) -> usize {
    let cap = ceil.min(s.len());
    while idx < cap && !s.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}
