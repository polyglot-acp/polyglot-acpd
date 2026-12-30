//! Transport-boundary Catalog/Detail translator, `250 ms` running-entry throttle, and
//! on-demand pagination request handler for `acpd-daemon` (`ADR 0007`).

use std::collections::HashMap;
use std::time::Duration;

use acpd_core::catalog_pager::{
    is_throttleable_running_patch, running_patch_snapshot_of, CatalogProjectionState,
    DetailSourceRef, EnvelopeShell, RunningPatchSnapshot,
};
use acpd_core::engine::AcpdEngine;
use acpd_core::hub::{
    ApprovalRequestedEvent, CatalogDeltaOp, CatalogErrorCode, CatalogSessionDelta, DetailTarget,
    Envelope, NodeFileStreamPullRequest, SessionDelta, SessionEntriesPageRequest,
    SessionEntryDetailGetRequest, SessionSnapshotEvent, SideBranchSummaryIndex, TranscriptDeltaOp,
    TranscriptEntry, MAX_WIRE_PAGE_BYTES, RUNNING_CATALOG_THROTTLE_MS,
};
use acpd_core::now_rfc3339;
use serde::Deserialize;
use serde_json::json;
use tokio::time::Instant;
use uuid::Uuid;

const MAX_THROTTLE_TRACKED_ENTRIES: usize = 4_096;

/// Output of translating an outbound engine event or inbound paginated request.
#[derive(Debug, Default)]
pub struct RoutedFrames {
    /// Control-lane frames (heartbeats, acks, errors, deltas, approvals).
    pub control_frames: Vec<Envelope>,
    /// Bulk page-lane frames (`session.snapshot`, `session.entries.page.result`,
    /// `session.entry.detail.result`, `session.branch.peek.result`).
    pub page_frames: Vec<Envelope>,
}

/// Disposition of an inbound Hub envelope at the daemon transport boundary.
#[derive(Debug)]
pub enum InboundDisposition {
    /// Handled directly at the daemon boundary (no engine dispatch needed).
    Handled(RoutedFrames),
    /// Parsed `node.file.stream.pull` request to execute on a bounded streaming task.
    FileStreamPull(NodeFileStreamPullRequest),
    /// Forward unchanged to `AcpdEngine::handle_envelope`.
    ForwardToEngine(Envelope),
}

#[derive(Debug, Clone)]
struct PendingThrottledPatch {
    session_id: String,
    seq: u64,
    coalesce_window_ms: u32,
    node_id: Option<String>,
    op: CatalogDeltaOp,
    due_at: Instant,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawBranchPeekResult {
    session_id: String,
    mainline_epoch: u64,
    #[serde(default)]
    mainline_delta: Vec<TranscriptEntry>,
    #[serde(default)]
    sibling_summaries: Vec<SideBranchSummaryIndex>,
    #[serde(default)]
    peer_entries: Option<Vec<TranscriptEntry>>,
}

/// Per-peer Catalog/Detail bridge enforcing `ADR 0007` strictly on the wire while leaving
/// `AcpdEngine` and `acpd-ffi` internal models untouched.
pub struct DaemonCatalogBridge {
    projector: CatalogProjectionState,
    throttle_window: Duration,
    last_flushed_running: HashMap<String, RunningPatchSnapshot>,
    last_emitted_at: HashMap<String, Instant>,
    pending_running: HashMap<String, PendingThrottledPatch>,
}

impl Default for DaemonCatalogBridge {
    fn default() -> Self {
        Self::new()
    }
}

impl DaemonCatalogBridge {
    /// Creates a new bridge with the normative `250 ms` running-entry throttle window.
    pub fn new() -> Self {
        Self::with_throttle_window(Duration::from_millis(RUNNING_CATALOG_THROTTLE_MS))
    }

    /// Creates a new bridge with an explicit throttle window (useful for deterministic tests).
    pub fn with_throttle_window(throttle_window: Duration) -> Self {
        Self {
            projector: CatalogProjectionState::new(),
            throttle_window,
            last_flushed_running: HashMap::new(),
            last_emitted_at: HashMap::new(),
            pending_running: HashMap::new(),
        }
    }

    /// Returns the earliest deadline among buffered running-entry patches, or `None` when
    /// idle so the peer select loop performs zero background polling.
    pub fn next_throttle_deadline(&self) -> Option<Instant> {
        self.pending_running.values().map(|p| p.due_at).min()
    }

    /// Flushes all running-entry patches whose `250 ms` coalesce deadline has elapsed.
    pub fn flush_due_throttled(&mut self, now: Instant) -> Vec<Envelope> {
        let due_keys: Vec<String> = self
            .pending_running
            .iter()
            .filter(|(_, p)| p.due_at <= now)
            .map(|(k, _)| k.clone())
            .collect();
        if due_keys.is_empty() {
            return Vec::new();
        }

        // Group due ops by (session_id, node_id) so multiple entries coalesce cleanly.
        let mut by_session: HashMap<String, (u64, u32, Option<String>, Vec<CatalogDeltaOp>)> =
            HashMap::new();
        for key in due_keys {
            if let Some(pending) = self.pending_running.remove(&key) {
                if let Some((_, snap)) = running_patch_snapshot_of(&pending.op) {
                    self.last_flushed_running.insert(key.clone(), snap);
                }
                self.last_emitted_at.insert(key, now);
                let entry = by_session.entry(pending.session_id).or_insert_with(|| {
                    (
                        pending.seq,
                        pending.coalesce_window_ms,
                        pending.node_id,
                        Vec::new(),
                    )
                });
                entry.0 = entry.0.max(pending.seq);
                entry.3.push(pending.op);
            }
        }

        let mut out = Vec::new();
        for (session_id, (seq, coalesce_window_ms, node_id, ops)) in by_session {
            let mut batch: Vec<CatalogDeltaOp> = Vec::new();
            for op in ops {
                let shell = EnvelopeShell {
                    id: format!("cat-delta-{}", Uuid::new_v4().simple()),
                    message_type: "session.delta".to_string(),
                    timestamp: now_rfc3339(),
                    node_id: node_id.clone(),
                    correlation_id: None,
                };
                let mut trial = batch.clone();
                trial.push(op.clone());
                let probe = CatalogSessionDelta {
                    session_id: session_id.clone(),
                    seq,
                    coalesce_window_ms,
                    ops: trial,
                };
                if shell.encoded_len(&probe) <= MAX_WIRE_PAGE_BYTES || batch.is_empty() {
                    batch.push(op);
                } else {
                    let payload = CatalogSessionDelta {
                        session_id: session_id.clone(),
                        seq,
                        coalesce_window_ms,
                        ops: std::mem::take(&mut batch),
                    };
                    out.push(shell.wrap(&payload));
                    batch.push(op);
                }
            }
            if !batch.is_empty() {
                let shell = EnvelopeShell {
                    id: format!("cat-delta-{}", Uuid::new_v4().simple()),
                    message_type: "session.delta".to_string(),
                    timestamp: now_rfc3339(),
                    node_id,
                    correlation_id: None,
                };
                let payload = CatalogSessionDelta {
                    session_id,
                    seq,
                    coalesce_window_ms,
                    ops: batch,
                };
                out.push(shell.wrap(&payload));
            }
        }
        out
    }

    /// Inspects an inbound Hub envelope and handles catalog pagination, on-demand detail pulls,
    /// and `node.file.stream.pull` directly at the daemon transport boundary.
    pub async fn handle_inbound(
        &mut self,
        engine: &AcpdEngine,
        env: Envelope,
        effective_node_id: &str,
    ) -> InboundDisposition {
        match env.message_type.as_str() {
            "session.entries.page" => {
                let routed = self
                    .handle_entries_page(engine, &env, effective_node_id)
                    .await;
                InboundDisposition::Handled(routed)
            }
            "session.entry.detail.get" => {
                let routed = self
                    .handle_entry_detail_get(engine, &env, effective_node_id)
                    .await;
                InboundDisposition::Handled(routed)
            }
            "node.file.stream.pull" => {
                match serde_json::from_value::<NodeFileStreamPullRequest>(env.payload.clone()) {
                    Ok(req) => InboundDisposition::FileStreamPull(req),
                    Err(err) => {
                        let err_env = build_error_envelope(
                            &env,
                            effective_node_id,
                            CatalogErrorCode::InvalidPayload,
                            &format!("invalid node.file.stream.pull payload: {err}"),
                        );
                        InboundDisposition::Handled(RoutedFrames {
                            control_frames: vec![err_env],
                            page_frames: Vec::new(),
                        })
                    }
                }
            }
            "session.delete" => {
                if let Some(sid) = env.payload.get("sessionId").and_then(|v| v.as_str()) {
                    self.evict_session(sid);
                }
                InboundDisposition::ForwardToEngine(env)
            }
            _ => InboundDisposition::ForwardToEngine(env),
        }
    }

    /// Translates an outbound [`AcpdEngine`] event into strict `<= 256 KiB` ADR 0007 catalog
    /// wire envelopes split across `control_frames` and `page_frames`.
    pub async fn translate_outbound(
        &mut self,
        engine: &AcpdEngine,
        env: Envelope,
        effective_node_id: &str,
        now: Instant,
    ) -> RoutedFrames {
        match env.message_type.as_str() {
            "session.snapshot" => self.translate_snapshot(env, effective_node_id),
            "session.delta" => {
                self.translate_delta(engine, env, effective_node_id, now)
                    .await
            }
            "approval.requested" | "approval.request" => {
                self.translate_approval_requested(env, effective_node_id)
            }
            "session.branch.peek.result" => {
                self.translate_branch_peek_result(env, effective_node_id)
            }
            _ => RoutedFrames {
                control_frames: vec![env],
                page_frames: Vec::new(),
            },
        }
    }

    fn evict_session(&mut self, session_id: &str) {
        self.projector.evict_session(session_id);
        let prefix = format!("{session_id}/");
        self.last_flushed_running
            .retain(|k, _| !k.starts_with(&prefix));
        self.last_emitted_at.retain(|k, _| !k.starts_with(&prefix));
        self.pending_running.retain(|k, _| !k.starts_with(&prefix));
    }

    fn enforce_throttle_cap(&mut self) {
        if self.last_flushed_running.len() >= MAX_THROTTLE_TRACKED_ENTRIES {
            let drop_n = self.last_flushed_running.len() / 4;
            let keys: Vec<String> = self
                .last_flushed_running
                .keys()
                .take(drop_n)
                .cloned()
                .collect();
            for k in keys {
                self.last_flushed_running.remove(&k);
                self.last_emitted_at.remove(&k);
            }
        }
    }

    async fn handle_entries_page(
        &mut self,
        engine: &AcpdEngine,
        env: &Envelope,
        effective_node_id: &str,
    ) -> RoutedFrames {
        let req = match serde_json::from_value::<SessionEntriesPageRequest>(env.payload.clone()) {
            Ok(r) => r,
            Err(err) => {
                return RoutedFrames {
                    control_frames: vec![build_error_envelope(
                        env,
                        effective_node_id,
                        CatalogErrorCode::InvalidPayload,
                        &format!("invalid session.entries.page payload: {err}"),
                    )],
                    page_frames: Vec::new(),
                };
            }
        };

        let Some((entries, _)) = engine.session_entries_snapshot(&req.session_id).await else {
            return RoutedFrames {
                control_frames: vec![build_error_envelope(
                    env,
                    effective_node_id,
                    CatalogErrorCode::SessionNotFound,
                    &format!("session {:?} not found", req.session_id),
                )],
                page_frames: Vec::new(),
            };
        };

        let corr = request_correlation_id(env);
        let shell = EnvelopeShell {
            id: format!("page-{}", Uuid::new_v4().simple()),
            message_type: "session.entries.page.result".to_string(),
            timestamp: now_rfc3339(),
            node_id: Some(effective_node_id.to_string()),
            correlation_id: Some(corr),
        };

        match self.projector.build_catalog_entries_page(
            &req.session_id,
            &entries,
            req.before_cursor.as_ref(),
            req.max_entries,
            &shell,
        ) {
            Ok(result) => RoutedFrames {
                control_frames: Vec::new(),
                page_frames: vec![shell.wrap(&result)],
            },
            Err(code) => RoutedFrames {
                control_frames: vec![build_error_envelope(
                    env,
                    effective_node_id,
                    code,
                    &format!("session.entries.page failed: {}", code.as_str()),
                )],
                page_frames: Vec::new(),
            },
        }
    }

    async fn handle_entry_detail_get(
        &mut self,
        engine: &AcpdEngine,
        env: &Envelope,
        effective_node_id: &str,
    ) -> RoutedFrames {
        let req = match serde_json::from_value::<SessionEntryDetailGetRequest>(env.payload.clone())
        {
            Ok(r) => r,
            Err(err) => {
                return RoutedFrames {
                    control_frames: vec![build_error_envelope(
                        env,
                        effective_node_id,
                        CatalogErrorCode::InvalidPayload,
                        &format!("invalid session.entry.detail.get payload: {err}"),
                    )],
                    page_frames: Vec::new(),
                };
            }
        };

        let corr = request_correlation_id(env);
        let shell = EnvelopeShell {
            id: format!("detail-{}", Uuid::new_v4().simple()),
            message_type: "session.entry.detail.result".to_string(),
            timestamp: now_rfc3339(),
            node_id: Some(effective_node_id.to_string()),
            correlation_id: Some(corr),
        };

        let kinds_slice = req.kinds.as_deref();
        let result = match &req.target {
            DetailTarget::Entry {
                entry_id,
                trace_entry_id,
            } => {
                let entry_lookup = engine
                    .session_entry_by_id(&req.session_id, entry_id, trace_entry_id.as_deref())
                    .await;
                let Some((entry, _)) = entry_lookup else {
                    let code = if engine
                        .session_entries_snapshot(&req.session_id)
                        .await
                        .is_some()
                    {
                        CatalogErrorCode::EntryNotFound
                    } else {
                        CatalogErrorCode::SessionNotFound
                    };
                    return RoutedFrames {
                        control_frames: vec![build_error_envelope(
                            env,
                            effective_node_id,
                            code,
                            &format!("detail target not found: {}", code.as_str()),
                        )],
                        page_frames: Vec::new(),
                    };
                };
                self.projector.build_entry_detail_page(
                    &req.session_id,
                    &req.target,
                    DetailSourceRef::Entry {
                        entry: &entry,
                        entry_id,
                        trace_entry_id: trace_entry_id.as_deref(),
                    },
                    kinds_slice,
                    req.cursor.as_ref(),
                    req.if_none_match_tag.as_deref(),
                    &shell,
                )
            }
            DetailTarget::Approval { approval_id } => {
                let Some(approval) = engine
                    .pending_approval_by_id(&req.session_id, approval_id)
                    .await
                else {
                    let code = if engine
                        .session_entries_snapshot(&req.session_id)
                        .await
                        .is_some()
                    {
                        CatalogErrorCode::EntryNotFound
                    } else {
                        CatalogErrorCode::SessionNotFound
                    };
                    return RoutedFrames {
                        control_frames: vec![build_error_envelope(
                            env,
                            effective_node_id,
                            code,
                            &format!("pending approval {approval_id:?} not found"),
                        )],
                        page_frames: Vec::new(),
                    };
                };
                self.projector.build_entry_detail_page(
                    &req.session_id,
                    &req.target,
                    DetailSourceRef::Approval(&approval),
                    kinds_slice,
                    req.cursor.as_ref(),
                    req.if_none_match_tag.as_deref(),
                    &shell,
                )
            }
        };

        match result {
            Ok(detail_res) => RoutedFrames {
                control_frames: Vec::new(),
                page_frames: vec![shell.wrap(&detail_res)],
            },
            Err(code) => RoutedFrames {
                control_frames: vec![build_error_envelope(
                    env,
                    effective_node_id,
                    code,
                    &format!("session.entry.detail.get failed: {}", code.as_str()),
                )],
                page_frames: Vec::new(),
            },
        }
    }

    fn translate_snapshot(&mut self, env: Envelope, effective_node_id: &str) -> RoutedFrames {
        let Ok(snap) = serde_json::from_value::<SessionSnapshotEvent>(env.payload.clone()) else {
            return RoutedFrames {
                control_frames: vec![env],
                page_frames: Vec::new(),
            };
        };

        let shell = EnvelopeShell {
            id: env.id.clone(),
            message_type: "session.snapshot".to_string(),
            timestamp: env.timestamp.clone(),
            node_id: Some(effective_node_id.to_string()),
            correlation_id: env.correlation_id.clone(),
        };

        // ADR 0007 §4.7: each active pending approval is delivered as its own <= 256 KiB
        // `approval.requested` frame rather than embedded inside `session.snapshot`.
        let mut emitted_approval_ids: Vec<String> =
            Vec::with_capacity(snap.pending_approvals.len());
        let mut approval_frames: Vec<Envelope> = Vec::with_capacity(snap.pending_approvals.len());
        for approval_ref in &snap.pending_approvals {
            let mut approval = approval_ref.clone();
            approval.node_id = Some(effective_node_id.to_string());
            let app_shell = EnvelopeShell {
                id: format!("appr-snap-{}", Uuid::new_v4().simple()),
                message_type: "approval.requested".to_string(),
                timestamp: now_rfc3339(),
                node_id: Some(effective_node_id.to_string()),
                correlation_id: None,
            };
            match self
                .projector
                .build_paginated_approval_requested(&approval, &app_shell)
            {
                Ok(paginated) => {
                    emitted_approval_ids.push(approval.approval_id.clone());
                    approval_frames.push(app_shell.wrap(&paginated));
                }
                Err(code) => {
                    tracing::warn!(
                        session_id = %snap.header.id,
                        approval_id = %approval.approval_id,
                        code = code.as_str(),
                        "Skipping pending approval that failed catalog pagination during snapshot"
                    );
                }
            }
        }

        let mut routed = RoutedFrames::default();
        match self.projector.build_catalog_snapshot(&snap, &shell) {
            Ok(mut cat_snap) => {
                cat_snap.pending_approval_ids = emitted_approval_ids;
                routed.page_frames.push(shell.wrap(&cat_snap));
            }
            Err(code) => {
                routed.control_frames.push(build_error_envelope(
                    &env,
                    effective_node_id,
                    code,
                    &format!("failed projecting catalog snapshot: {}", code.as_str()),
                ));
                return routed;
            }
        }
        routed.control_frames.extend(approval_frames);

        routed
    }

    async fn translate_delta(
        &mut self,
        engine: &AcpdEngine,
        env: Envelope,
        effective_node_id: &str,
        now: Instant,
    ) -> RoutedFrames {
        let Ok(delta) = serde_json::from_value::<SessionDelta>(env.payload.clone()) else {
            return RoutedFrames {
                control_frames: vec![env],
                page_frames: Vec::new(),
            };
        };

        // Pre-fetch referenced live entries once so synchronous projection stays lock-free.
        let mut live_entries: HashMap<String, (TranscriptEntry, u64)> = HashMap::new();
        for op in &delta.ops {
            let maybe_eid = match op {
                TranscriptDeltaOp::EntryAppend { entry } => {
                    Some(acpd_core::reducer::entry_id_of(entry))
                }
                TranscriptDeltaOp::EntryUpdate { entry_id, .. }
                | TranscriptDeltaOp::TextAppend { entry_id, .. }
                | TranscriptDeltaOp::EntryFinalize { entry_id, .. }
                | TranscriptDeltaOp::ToolCallPatch { entry_id, .. } => Some(entry_id.as_str()),
                _ => None,
            };
            if let Some(eid) = maybe_eid {
                if !live_entries.contains_key(eid) {
                    if let Some(found) = engine
                        .session_entry_by_id(&delta.session_id, eid, None)
                        .await
                    {
                        live_entries.insert(eid.to_string(), found);
                    }
                }
            }
        }

        // Reserve worst-case multi-batch ID suffix (`-p9999`) during sizing so batch `idx >= 1`
        // (`format!("{}-p{}", env.id, idx)`) can never cross `MAX_WIRE_PAGE_BYTES` after sizing.
        let sizing_shell = EnvelopeShell {
            id: format!("{}-p9999", env.id),
            message_type: "session.delta".to_string(),
            timestamp: env.timestamp.clone(),
            node_id: Some(effective_node_id.to_string()),
            correlation_id: env.correlation_id.clone(),
        };

        let batches = self
            .projector
            .project_catalog_delta(&delta, &sizing_shell, |eid| live_entries.get(eid).cloned());

        let mut immediate_batches: Vec<CatalogSessionDelta> = Vec::new();
        for batch in batches {
            let mut immediate_ops: Vec<CatalogDeltaOp> = Vec::new();
            for op in batch.ops {
                if let Some((eid, snap)) = running_op_key(&op).and_then(|eid| {
                    let key = format!("{}/{eid}", batch.session_id);
                    is_throttleable_running_patch(&op, self.last_flushed_running.get(&key))
                        .map(|(_, s)| (eid, s))
                }) {
                    let key = format!("{}/{eid}", batch.session_id);
                    if let Some(&last_at) = self.last_emitted_at.get(&key) {
                        let next_due = last_at + self.throttle_window;
                        if now < next_due {
                            self.enforce_throttle_cap();
                            self.pending_running.insert(
                                key,
                                PendingThrottledPatch {
                                    session_id: batch.session_id.clone(),
                                    seq: batch.seq,
                                    coalesce_window_ms: batch.coalesce_window_ms,
                                    node_id: Some(effective_node_id.to_string()),
                                    op,
                                    due_at: next_due,
                                },
                            );
                            continue;
                        }
                    }
                    self.pending_running.remove(&key);
                    self.enforce_throttle_cap();
                    self.last_flushed_running.insert(key.clone(), snap);
                    self.last_emitted_at.insert(key, now);
                    immediate_ops.push(op);
                    continue;
                }

                // Immediate (0 ms) op: clear any superseded buffered running patch for the same entry.
                if let Some(eid) = patch_entry_id(&op) {
                    let key = format!("{}/{eid}", batch.session_id);
                    self.pending_running.remove(&key);
                    if let Some((_, snap)) = running_patch_snapshot_of(&op) {
                        self.enforce_throttle_cap();
                        self.last_flushed_running.insert(key.clone(), snap);
                        self.last_emitted_at.insert(key, now);
                    } else {
                        self.last_flushed_running.remove(&key);
                        self.last_emitted_at.remove(&key);
                    }
                }
                immediate_ops.push(op);
            }

            if !immediate_ops.is_empty() {
                immediate_batches.push(CatalogSessionDelta {
                    session_id: batch.session_id,
                    seq: batch.seq,
                    coalesce_window_ms: batch.coalesce_window_ms,
                    ops: immediate_ops,
                });
            }
        }

        let mut control_frames = Vec::with_capacity(immediate_batches.len());
        for (idx, b) in immediate_batches.into_iter().enumerate() {
            let batch_shell = EnvelopeShell {
                id: if idx == 0 {
                    env.id.clone()
                } else {
                    format!("{}-p{}", env.id, idx)
                },
                message_type: "session.delta".to_string(),
                timestamp: env.timestamp.clone(),
                node_id: Some(effective_node_id.to_string()),
                correlation_id: env.correlation_id.clone(),
            };
            control_frames.push(batch_shell.wrap(&b));
        }

        RoutedFrames {
            control_frames,
            page_frames: Vec::new(),
        }
    }

    fn translate_approval_requested(
        &mut self,
        env: Envelope,
        effective_node_id: &str,
    ) -> RoutedFrames {
        let Ok(mut approval) =
            serde_json::from_value::<ApprovalRequestedEvent>(env.payload.clone())
        else {
            return RoutedFrames {
                control_frames: vec![env],
                page_frames: Vec::new(),
            };
        };
        approval.node_id = Some(effective_node_id.to_string());
        let shell = EnvelopeShell {
            id: env.id.clone(),
            message_type: env.message_type.clone(),
            timestamp: env.timestamp.clone(),
            node_id: Some(effective_node_id.to_string()),
            correlation_id: env.correlation_id.clone(),
        };
        match self
            .projector
            .build_paginated_approval_requested(&approval, &shell)
        {
            Ok(paginated) => RoutedFrames {
                control_frames: vec![shell.wrap(&paginated)],
                page_frames: Vec::new(),
            },
            Err(code) => RoutedFrames {
                control_frames: vec![build_error_envelope(
                    &env,
                    effective_node_id,
                    code,
                    &format!("failed paginating approval.requested: {}", code.as_str()),
                )],
                page_frames: Vec::new(),
            },
        }
    }

    fn translate_branch_peek_result(
        &mut self,
        env: Envelope,
        effective_node_id: &str,
    ) -> RoutedFrames {
        let Ok(raw) = serde_json::from_value::<RawBranchPeekResult>(env.payload.clone()) else {
            return RoutedFrames {
                control_frames: Vec::new(),
                page_frames: vec![env],
            };
        };
        let mut projected = self.projector.project_branch_peek_result(
            &raw.session_id,
            raw.mainline_epoch,
            &raw.mainline_delta,
            raw.sibling_summaries,
            raw.peer_entries.as_deref(),
        );
        let shell = EnvelopeShell {
            id: env.id.clone(),
            message_type: "session.branch.peek.result".to_string(),
            timestamp: env.timestamp.clone(),
            node_id: Some(effective_node_id.to_string()),
            correlation_id: env.correlation_id.clone(),
        };
        // Bound peek result to 256 KiB by dropping oldest entries first if needed.
        while shell.encoded_len(&projected) > MAX_WIRE_PAGE_BYTES {
            if let Some(ref mut peer) = projected.peer_entries {
                if !peer.is_empty() {
                    peer.remove(0);
                    continue;
                }
            }
            if !projected.mainline_delta.is_empty() {
                projected.mainline_delta.remove(0);
                continue;
            }
            return RoutedFrames {
                control_frames: vec![build_error_envelope(
                    &env,
                    effective_node_id,
                    CatalogErrorCode::PayloadTooLarge,
                    "session.branch.peek.result exceeds 256 KiB wire ceiling",
                )],
                page_frames: Vec::new(),
            };
        }
        RoutedFrames {
            control_frames: Vec::new(),
            page_frames: vec![shell.wrap(&projected)],
        }
    }
}

fn request_correlation_id(env: &Envelope) -> String {
    env.correlation_id
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(&env.id)
        .to_string()
}

fn build_error_envelope(
    req: &Envelope,
    effective_node_id: &str,
    code: CatalogErrorCode,
    message: &str,
) -> Envelope {
    let mut err_env = Envelope::new(
        format!("err-{}", Uuid::new_v4().simple()),
        "error",
        now_rfc3339(),
        json!({
            "code": code.as_str(),
            "message": message,
            "retryable": code.is_retryable(),
        }),
    );
    err_env.node_id = Some(effective_node_id.to_string());
    err_env.correlation_id = Some(request_correlation_id(req));
    err_env
}

fn running_op_key(op: &CatalogDeltaOp) -> Option<String> {
    match op {
        CatalogDeltaOp::ToolCallPatch { entry_id, .. }
        | CatalogDeltaOp::ThoughtPatch { entry_id, .. }
        | CatalogDeltaOp::LocalShellPatch { entry_id, .. } => Some(entry_id.clone()),
        _ => None,
    }
}

fn patch_entry_id(op: &CatalogDeltaOp) -> Option<&str> {
    match op {
        CatalogDeltaOp::ToolCallPatch { entry_id, .. }
        | CatalogDeltaOp::ThoughtPatch { entry_id, .. }
        | CatalogDeltaOp::LocalShellPatch { entry_id, .. }
        | CatalogDeltaOp::EntryFinalize { entry_id, .. } => Some(entry_id.as_str()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use acpd_core::acp::ToolCallStatus;
    use acpd_core::engine::EngineConfig;

    #[tokio::test]
    async fn running_patch_coalesces_within_throttle_window_and_flushes_immediately_on_completion()
    {
        let engine = AcpdEngine::new(EngineConfig {
            node_id: "node-throttle-test".to_string(),
            node_name: "Throttle Test".to_string(),
            ..Default::default()
        })
        .await
        .expect("engine");

        let sid = "sess-throttle-1";
        let hydrate = Envelope::new(
            "h-1",
            "session.hydrate",
            now_rfc3339(),
            json!({
                "sessionId": sid,
                "agentId": "agy",
                "workspacePath": "/tmp/synth-ws",
                "title": "Throttle Session",
                "initialSeq": 1,
                "entries": []
            }),
        );
        engine.handle_envelope(hydrate).await;

        let mut bridge = DaemonCatalogBridge::with_throttle_window(Duration::from_millis(250));
        let t0 = Instant::now();

        let make_patch_env = |seq: u64, status: ToolCallStatus| {
            Envelope::new(
                format!("d-{seq}"),
                "session.delta",
                now_rfc3339(),
                serde_json::to_value(SessionDelta {
                    session_id: sid.to_string(),
                    seq,
                    coalesce_window_ms: 50,
                    ops: vec![TranscriptDeltaOp::ToolCallPatch {
                        entry_id: "tc-run-1".to_string(),
                        tool_call_id: "call-1".to_string(),
                        title: None,
                        kind: None,
                        status: Some(status),
                        content: None,
                        locations: None,
                        raw_input: None,
                        raw_output: None,
                        terminal_exit_code: None,
                        terminal_meta_id: None,
                        terminal_output_delta: None,
                    }],
                })
                .unwrap(),
            )
        };

        // 1. First running patch flushes immediately at t0.
        let r1 = bridge
            .translate_outbound(
                &engine,
                make_patch_env(2, ToolCallStatus::InProgress),
                "node-throttle-test",
                t0,
            )
            .await;
        assert_eq!(r1.control_frames.len(), 1);
        assert!(bridge.next_throttle_deadline().is_none());

        // 2. Rapid pure-growth patches at t0+50ms and t0+100ms coalesce inside the 250ms window.
        let r2 = bridge
            .translate_outbound(
                &engine,
                make_patch_env(3, ToolCallStatus::InProgress),
                "node-throttle-test",
                t0 + Duration::from_millis(50),
            )
            .await;
        assert!(r2.control_frames.is_empty());
        let deadline = bridge.next_throttle_deadline().expect("scheduled deadline");
        assert_eq!(deadline, t0 + Duration::from_millis(250));

        let r3 = bridge
            .translate_outbound(
                &engine,
                make_patch_env(4, ToolCallStatus::InProgress),
                "node-throttle-test",
                t0 + Duration::from_millis(100),
            )
            .await;
        assert!(r3.control_frames.is_empty());

        // 3. Advancing to t0+250ms flushes exactly 1 coalesced delta and clears deadline (zero idle polling).
        let flushed = bridge.flush_due_throttled(t0 + Duration::from_millis(250));
        assert_eq!(flushed.len(), 1);
        assert!(bridge.next_throttle_deadline().is_none());

        // 4. Buffer another running patch at t0+300ms, then immediately transition to Completed at t0+320ms.
        let r4 = bridge
            .translate_outbound(
                &engine,
                make_patch_env(5, ToolCallStatus::InProgress),
                "node-throttle-test",
                t0 + Duration::from_millis(300),
            )
            .await;
        assert!(r4.control_frames.is_empty());
        assert!(bridge.next_throttle_deadline().is_some());

        // Update engine entry status to Completed via re-hydrate/status transition delta check:
        // Directly sending a non-running ToolCallPatch (Completed) supersedes buffered running patch at 0ms.
        let completed_env = Envelope::new(
            "d-6",
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(SessionDelta {
                session_id: sid.to_string(),
                seq: 6,
                coalesce_window_ms: 50,
                ops: vec![TranscriptDeltaOp::EntryFinalize {
                    entry_id: "tc-run-1".to_string(),
                    completed_at: Some(now_rfc3339()),
                    is_streaming: false,
                    exit_code: Some(0),
                    duration_ms: Some(320),
                    turn_usage: None,
                    turn_duration_ms: None,
                }],
            })
            .unwrap(),
        );
        let r5 = bridge
            .translate_outbound(
                &engine,
                completed_env,
                "node-throttle-test",
                t0 + Duration::from_millis(320),
            )
            .await;
        assert_eq!(
            r5.control_frames.len(),
            1,
            "finalization must flush immediately at 0ms"
        );
        assert!(
            bridge.next_throttle_deadline().is_none(),
            "buffered running patch must be cleared upon immediate transition"
        );
    }
}
