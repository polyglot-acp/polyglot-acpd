//! Transport-boundary Catalog/Detail translator, `O(1)` pre-projection `250 ms` running-entry
//! throttle, per-session contiguous wire `seq` numbering + replay ring, and bounded-window
//! pagination request handler for `acpd-daemon` (`ADR 0007`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Duration;

use acpd_core::acp::{ToolCallContent, ToolCallStatus};
use acpd_core::catalog_pager::{
    CatalogProjectionState, DetailSourceRef, EnvelopeShell, DEFAULT_CATALOG_PAGE_MAX_ENTRIES,
};
use acpd_core::engine::AcpdEngine;
use acpd_core::hub::{
    ApprovalRequestedEvent, CatalogDeltaOp, CatalogEntry, CatalogErrorCode, CatalogSessionDelta,
    DetailTarget, Envelope, NodeFileStreamPullRequest, SessionDelta, SessionEntriesPageRequest,
    SessionEntryDetailGetRequest, SessionSnapshotEvent, SessionSubscribeRequest,
    SideBranchSummaryIndex, TranscriptDeltaOp, TranscriptEntry, MAX_WIRE_PAGE_BYTES,
    RUNNING_CATALOG_THROTTLE_MS,
};
use acpd_core::now_rfc3339;
use serde::Deserialize;
use serde_json::json;
use tokio::time::Instant;
use uuid::Uuid;

const MAX_THROTTLE_TRACKED_ENTRIES: usize = 4_096;
const MAX_WIRE_SESSIONS: usize = 1_024;
const MAX_WIRE_DELTA_RING_FRAMES: usize = 256;
const MAX_WIRE_DELTA_RING_BYTES: usize = 2 * 1024 * 1024;

/// Output of translating an outbound engine event or inbound paginated request.
#[derive(Debug, Default)]
pub struct RoutedFrames {
    /// Urgent control-lane frames (heartbeats, acks, errors, approvals, registration).
    /// Always preempt bulk pages and deltas.
    pub control_frames: Vec<Envelope>,
    /// Per-session `session.delta` frames. Ordered strictly AFTER any queued `session.snapshot`
    /// for the same session without blocking other sessions or urgent control frames.
    pub delta_frames: Vec<Envelope>,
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
    /// Forward to `AcpdEngine::handle_envelope`.
    ForwardToEngine(Envelope),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TrackedRunningKind {
    ToolCall {
        status: ToolCallStatus,
        is_portal_tool: bool,
    },
    Thought,
    LocalShell,
}

#[derive(Debug, Clone)]
struct RunningEntryThrottleState {
    kind: TrackedRunningKind,
    last_emitted_at: Instant,
}

/// Lightweight O(1) dirty marker recorded when a pure running-entry growth op arrives inside
/// the entry's `250 ms` throttle window — holds zero cloned entry payloads or hashes.
#[derive(Debug, Clone)]
struct PendingDirtyEntry {
    session_id: String,
    entry_id: String,
    coalesce_window_ms: u32,
    node_id: Option<String>,
    due_at: Instant,
}

#[derive(Debug, Default)]
struct SessionWireSeqState {
    current_seq: u64,
    has_emitted_baseline: bool,
    last_engine_seq: Option<u64>,
    pending_gap_before_next_delta: bool,
    ring: VecDeque<(CatalogSessionDelta, usize)>,
    ring_bytes: usize,
}

enum WireReplayDecision {
    UpToDate(u64),
    Deltas(Vec<CatalogSessionDelta>),
    NeedSnapshot,
}

impl SessionWireSeqState {
    fn stamp_snapshot(&mut self, engine_seq: u64, is_correlated: bool) -> u64 {
        let had_baseline = self.has_emitted_baseline;
        let stale = self.last_engine_seq.is_some_and(|prev| engine_seq < prev);
        let correlated_skipped_engine = had_baseline
            && is_correlated
            && self.last_engine_seq.is_some_and(|prev| engine_seq > prev);
        let clear_ring = !had_baseline || !is_correlated || stale || correlated_skipped_engine;

        if !had_baseline {
            self.current_seq = self.current_seq.max(engine_seq);
            self.has_emitted_baseline = true;
        }
        if clear_ring {
            self.ring.clear();
            self.ring_bytes = 0;
        }

        if stale {
            // Snapshot content predates an already-observed engine delta: never let subsequent
            // deltas appear contiguous after this stale baseline, and never regress
            // `last_engine_seq`.
            self.pending_gap_before_next_delta = true;
        } else if correlated_skipped_engine {
            // A unicast snapshot jumped past unseen engine deltas: already-subscribed peers on
            // this shared connection missed those deltas and do not receive this unicast snapshot,
            // so force a visible gap on the next emitted delta.
            self.last_engine_seq = Some(engine_seq);
            self.pending_gap_before_next_delta = true;
        } else {
            self.last_engine_seq = Some(engine_seq);
            if !had_baseline || !is_correlated {
                self.pending_gap_before_next_delta = false;
            }
        }
        self.current_seq
    }

    /// Tracks engine sequence continuity BEFORE `AffinitiesReplace` filtering or running-entry
    /// throttle deferral so suppressed deltas advance `last_engine_seq` without false gaps while
    /// any missed/out-of-order engine delta forces a visible wire seq gap on the next emitted
    /// delta.
    fn observe_engine_delta(&mut self, engine_seq: u64) -> bool {
        match self.last_engine_seq {
            Some(prev) => {
                if engine_seq != prev.saturating_add(1) {
                    self.pending_gap_before_next_delta = true;
                    self.ring.clear();
                    self.ring_bytes = 0;
                }
                if engine_seq > prev {
                    self.last_engine_seq = Some(engine_seq);
                }
            }
            None => {
                self.last_engine_seq = Some(engine_seq);
            }
        }
        self.pending_gap_before_next_delta
    }

    fn next_delta_seq(&mut self) -> u64 {
        if self.pending_gap_before_next_delta {
            self.pending_gap_before_next_delta = false;
            self.ring.clear();
            self.ring_bytes = 0;
            // Burn one wire seq so strict `seq == last + 1` receivers observe a visible gap and
            // trigger standard `session.subscribe` resync.
            self.current_seq = self.current_seq.saturating_add(1);
        }
        self.current_seq = self.current_seq.saturating_add(1);
        self.current_seq
    }

    fn record_emitted_delta(&mut self, delta: CatalogSessionDelta, wire_bytes: usize) {
        self.ring.push_back((delta, wire_bytes));
        self.ring_bytes = self.ring_bytes.saturating_add(wire_bytes);
        while self.ring.len() > MAX_WIRE_DELTA_RING_FRAMES
            || self.ring_bytes > MAX_WIRE_DELTA_RING_BYTES
        {
            if let Some((_, evicted_bytes)) = self.ring.pop_front() {
                self.ring_bytes = self.ring_bytes.saturating_sub(evicted_bytes);
            } else {
                break;
            }
        }
    }

    fn replay_since(&self, from_seq: u64) -> WireReplayDecision {
        if !self.has_emitted_baseline || self.pending_gap_before_next_delta {
            return WireReplayDecision::NeedSnapshot;
        }
        if from_seq == self.current_seq {
            return WireReplayDecision::UpToDate(self.current_seq);
        }
        if from_seq > self.current_seq {
            return WireReplayDecision::NeedSnapshot;
        }
        let Some((first, _)) = self.ring.front() else {
            return WireReplayDecision::NeedSnapshot;
        };
        if first.seq > from_seq.saturating_add(1) {
            return WireReplayDecision::NeedSnapshot;
        }
        let mut expected = from_seq.saturating_add(1);
        let mut missed = Vec::new();
        for (d, _) in &self.ring {
            if d.seq <= from_seq {
                continue;
            }
            if d.seq != expected {
                return WireReplayDecision::NeedSnapshot;
            }
            missed.push(d.clone());
            expected = expected.saturating_add(1);
        }
        if expected != self.current_seq.saturating_add(1) {
            return WireReplayDecision::NeedSnapshot;
        }
        WireReplayDecision::Deltas(missed)
    }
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
    running_throttle: HashMap<String, RunningEntryThrottleState>,
    pending_dirty: HashMap<String, PendingDirtyEntry>,
    wire_sessions: HashMap<String, SessionWireSeqState>,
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
            running_throttle: HashMap::new(),
            pending_dirty: HashMap::new(),
            wire_sessions: HashMap::new(),
        }
    }

    /// Returns the earliest deadline among buffered running-entry dirty markers, or `None` when
    /// idle so the peer select loop performs zero background polling.
    pub fn next_throttle_deadline(&self) -> Option<Instant> {
        self.pending_dirty.values().map(|p| p.due_at).min()
    }

    /// Flushes all running-entry dirty markers whose `250 ms` coalesce deadline has elapsed,
    /// fetching and projecting each due entry **once** and stamping strictly contiguous wire `seq`.
    pub async fn flush_due_throttled(
        &mut self,
        engine: &AcpdEngine,
        now: Instant,
    ) -> Vec<Envelope> {
        let due_keys: Vec<String> = self
            .pending_dirty
            .iter()
            .filter(|(_, p)| p.due_at <= now)
            .map(|(k, _)| k.clone())
            .collect();
        self.flush_dirty_keys(engine, due_keys, now).await
    }

    async fn flush_dirty_keys(
        &mut self,
        engine: &AcpdEngine,
        keys: Vec<String>,
        now: Instant,
    ) -> Vec<Envelope> {
        if keys.is_empty() {
            return Vec::new();
        }

        let mut by_session: HashMap<String, (u32, Option<String>, Vec<CatalogDeltaOp>)> =
            HashMap::new();
        for key in keys {
            let Some(pending) = self.pending_dirty.remove(&key) else {
                continue;
            };
            let Some((entry, entry_seq)) = engine
                .session_entry_by_id(&pending.session_id, &pending.entry_id, None)
                .await
            else {
                self.running_throttle.remove(&key);
                continue;
            };
            let Some(op) =
                self.projector
                    .project_single_running_patch(&pending.session_id, &entry, entry_seq)
            else {
                self.running_throttle.remove(&key);
                continue;
            };
            self.update_running_throttle_from_catalog_op(&pending.session_id, &op, now);
            let slot = by_session
                .entry(pending.session_id)
                .or_insert_with(|| (pending.coalesce_window_ms, pending.node_id, Vec::new()));
            slot.2.push(op);
        }

        let mut out = Vec::new();
        for (session_id, (coalesce_window_ms, node_id, ops)) in by_session {
            if ops.is_empty() {
                continue;
            }
            let sizing_seq = self
                .wire_sessions
                .get(&session_id)
                .map(|ws| ws.current_seq.saturating_add(1_000_000))
                .unwrap_or(1_000_000);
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
                    seq: sizing_seq,
                    coalesce_window_ms,
                    ops: trial,
                };
                if shell.encoded_len(&probe) <= MAX_WIRE_PAGE_BYTES || batch.is_empty() {
                    batch.push(op);
                } else {
                    out.push(self.emit_wire_delta(
                        &session_id,
                        coalesce_window_ms,
                        node_id.clone(),
                        None,
                        None,
                        std::mem::take(&mut batch),
                    ));
                    batch.push(op);
                }
            }
            if !batch.is_empty() {
                out.push(self.emit_wire_delta(
                    &session_id,
                    coalesce_window_ms,
                    node_id,
                    None,
                    None,
                    batch,
                ));
            }
        }
        out
    }

    /// Inspects an inbound Hub envelope and handles catalog pagination, on-demand detail pulls,
    /// `session.subscribe(fromSeq)` wire-seq replay/reset, and `node.file.stream.pull` directly
    /// at the daemon transport boundary.
    pub async fn handle_inbound(
        &mut self,
        engine: &AcpdEngine,
        mut env: Envelope,
        effective_node_id: &str,
    ) -> InboundDisposition {
        match env.message_type.as_str() {
            "session.subscribe" => {
                self.handle_subscribe_inbound(engine, env, effective_node_id)
                    .await
            }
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
                            delta_frames: Vec::new(),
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
            _ => {
                // Ensure no unintended mutations on passthrough envelopes.
                let _ = &mut env;
                InboundDisposition::ForwardToEngine(env)
            }
        }
    }

    async fn handle_subscribe_inbound(
        &mut self,
        engine: &AcpdEngine,
        mut env: Envelope,
        effective_node_id: &str,
    ) -> InboundDisposition {
        let Ok(req) = serde_json::from_value::<SessionSubscribeRequest>(env.payload.clone()) else {
            return InboundDisposition::ForwardToEngine(env);
        };
        let Some(from_seq) = req.from_seq else {
            return InboundDisposition::ForwardToEngine(env);
        };

        // Evaluate wire replay strictly against already-emitted wire_seq frames so we never
        // advance `wire_seq` and discard frames on `NeedSnapshot` (`ADR 0007 §4.4`). Any buffered
        // `pending_dirty` update continues to flush onto the wire on its normal 250 ms timer for
        // all subscribers together.
        let decision = self
            .wire_sessions
            .get(&req.session_id)
            .map(|ws| ws.replay_since(from_seq))
            .unwrap_or(WireReplayDecision::NeedSnapshot);

        match decision {
            WireReplayDecision::NeedSnapshot => {
                // Fresh connection, daemon restart, or cursor outside wire delta ring:
                // strip stale `fromSeq` so `AcpdEngine` emits a full baseline `session.snapshot`,
                // resetting client & Hub cursors cleanly (`ADR 0007 §4.4`).
                if let Some(obj) = env.payload.as_object_mut() {
                    obj.remove("fromSeq");
                }
                InboundDisposition::ForwardToEngine(env)
            }
            WireReplayDecision::UpToDate(seq) => {
                if !engine.register_session_subscriber(&req.session_id).await {
                    return InboundDisposition::Handled(RoutedFrames {
                        control_frames: vec![build_error_envelope(
                            &env,
                            effective_node_id,
                            CatalogErrorCode::SessionNotFound,
                            &format!("session {:?} not found", req.session_id),
                        )],
                        delta_frames: Vec::new(),
                        page_frames: Vec::new(),
                    });
                }
                let mut ack = Envelope::new(
                    format!("ack-{}", Uuid::new_v4().simple()),
                    "ack",
                    now_rfc3339(),
                    json!({
                        "ok": true,
                        "status": "up_to_date",
                        "sessionId": req.session_id,
                        "seq": seq,
                    }),
                );
                ack.node_id = Some(effective_node_id.to_string());
                ack.correlation_id = Some(request_correlation_id(&env));

                let mut control_frames = vec![ack];
                control_frames.extend(
                    self.build_paginated_pending_approvals(
                        engine,
                        &req.session_id,
                        effective_node_id,
                    )
                    .await,
                );
                InboundDisposition::Handled(RoutedFrames {
                    control_frames,
                    delta_frames: Vec::new(),
                    page_frames: Vec::new(),
                })
            }
            WireReplayDecision::Deltas(missed) => {
                if !engine.register_session_subscriber(&req.session_id).await {
                    return InboundDisposition::Handled(RoutedFrames {
                        control_frames: vec![build_error_envelope(
                            &env,
                            effective_node_id,
                            CatalogErrorCode::SessionNotFound,
                            &format!("session {:?} not found", req.session_id),
                        )],
                        delta_frames: Vec::new(),
                        page_frames: Vec::new(),
                    });
                }
                let mut ack = Envelope::new(
                    format!("ack-{}", Uuid::new_v4().simple()),
                    "ack",
                    now_rfc3339(),
                    json!({
                        "ok": true,
                        "status": "replayed",
                        "sessionId": req.session_id,
                        "count": missed.len(),
                    }),
                );
                ack.node_id = Some(effective_node_id.to_string());
                ack.correlation_id = Some(request_correlation_id(&env));

                let mut control_frames = vec![ack];
                let mut delta_frames = Vec::with_capacity(missed.len());
                for delta in missed {
                    let shell = EnvelopeShell {
                        id: format!("cat-replay-{}", Uuid::new_v4().simple()),
                        message_type: "session.delta".to_string(),
                        timestamp: now_rfc3339(),
                        node_id: Some(effective_node_id.to_string()),
                        correlation_id: None,
                    };
                    delta_frames.push(shell.wrap(&delta));
                }
                control_frames.extend(
                    self.build_paginated_pending_approvals(
                        engine,
                        &req.session_id,
                        effective_node_id,
                    )
                    .await,
                );
                InboundDisposition::Handled(RoutedFrames {
                    control_frames,
                    delta_frames,
                    page_frames: Vec::new(),
                })
            }
        }
    }

    async fn build_paginated_pending_approvals(
        &mut self,
        engine: &AcpdEngine,
        session_id: &str,
        effective_node_id: &str,
    ) -> Vec<Envelope> {
        let pending = engine.pending_approvals_for(session_id).await;
        let mut out = Vec::with_capacity(pending.len());
        for mut approval in pending {
            approval.node_id = Some(effective_node_id.to_string());
            let app_shell = EnvelopeShell {
                id: format!("appr-sub-{}", Uuid::new_v4().simple()),
                message_type: "approval.requested".to_string(),
                timestamp: now_rfc3339(),
                node_id: Some(effective_node_id.to_string()),
                correlation_id: None,
            };
            if let Ok(paginated) = self
                .projector
                .build_paginated_approval_requested(&approval, &app_shell)
            {
                out.push(app_shell.wrap(&paginated));
            }
        }
        out
    }

    /// Translates an outbound [`AcpdEngine`] event into strict `<= 256 KiB` ADR 0007 catalog
    /// wire envelopes split across `control_frames`, `delta_frames`, and `page_frames`.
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
                delta_frames: Vec::new(),
                page_frames: Vec::new(),
            },
        }
    }

    fn evict_session(&mut self, session_id: &str) {
        self.projector.evict_session(session_id);
        self.wire_sessions.remove(session_id);
        let prefix = format!("{session_id}/");
        self.running_throttle.retain(|k, _| !k.starts_with(&prefix));
        self.pending_dirty.retain(|k, _| !k.starts_with(&prefix));
    }

    fn wire_session_mut(&mut self, session_id: &str) -> &mut SessionWireSeqState {
        if !self.wire_sessions.contains_key(session_id)
            && self.wire_sessions.len() >= MAX_WIRE_SESSIONS
        {
            if let Some(evict_key) = self.wire_sessions.keys().next().cloned() {
                self.wire_sessions.remove(&evict_key);
            }
        }
        self.wire_sessions
            .entry(session_id.to_string())
            .or_default()
    }

    fn enforce_throttle_cap(&mut self) {
        if self.running_throttle.len() >= MAX_THROTTLE_TRACKED_ENTRIES {
            let drop_n = self.running_throttle.len() / 4;
            let keys: Vec<String> = self.running_throttle.keys().take(drop_n).cloned().collect();
            for k in keys {
                self.running_throttle.remove(&k);
            }
        }
    }

    fn emit_wire_delta(
        &mut self,
        session_id: &str,
        coalesce_window_ms: u32,
        node_id: Option<String>,
        id_override: Option<String>,
        timestamp_override: Option<String>,
        ops: Vec<CatalogDeltaOp>,
    ) -> Envelope {
        let wire_seq = self.wire_session_mut(session_id).next_delta_seq();
        let payload = CatalogSessionDelta {
            session_id: session_id.to_string(),
            seq: wire_seq,
            coalesce_window_ms,
            ops,
        };
        let shell = EnvelopeShell {
            id: id_override.unwrap_or_else(|| format!("cat-delta-{}", Uuid::new_v4().simple())),
            message_type: "session.delta".to_string(),
            timestamp: timestamp_override.unwrap_or_else(now_rfc3339),
            node_id,
            correlation_id: None,
        };
        let env = shell.wrap(&payload);
        let wire_bytes = serde_json::to_vec(&env).map(|v| v.len()).unwrap_or(0);
        self.wire_session_mut(session_id)
            .record_emitted_delta(payload, wire_bytes);
        env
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
                    delta_frames: Vec::new(),
                    page_frames: Vec::new(),
                };
            }
        };

        let limit = req.max_entries.unwrap_or(DEFAULT_CATALOG_PAGE_MAX_ENTRIES);
        let window_res = engine
            .session_entries_page_window(&req.session_id, req.before_cursor.as_ref(), limit)
            .await;

        let window = match window_res {
            None => {
                return RoutedFrames {
                    control_frames: vec![build_error_envelope(
                        env,
                        effective_node_id,
                        CatalogErrorCode::SessionNotFound,
                        &format!("session {:?} not found", req.session_id),
                    )],
                    delta_frames: Vec::new(),
                    page_frames: Vec::new(),
                };
            }
            Some(Err(code)) => {
                return RoutedFrames {
                    control_frames: vec![build_error_envelope(
                        env,
                        effective_node_id,
                        code,
                        &format!("session.entries.page failed: {}", code.as_str()),
                    )],
                    delta_frames: Vec::new(),
                    page_frames: Vec::new(),
                };
            }
            Some(Ok(w)) => w,
        };

        let corr = request_correlation_id(env);
        let shell = EnvelopeShell {
            id: format!("page-{}", Uuid::new_v4().simple()),
            message_type: "session.entries.page.result".to_string(),
            timestamp: now_rfc3339(),
            node_id: Some(effective_node_id.to_string()),
            correlation_id: Some(corr),
        };

        match self.projector.build_catalog_entries_page_from_window(
            &req.session_id,
            window.total_entry_count,
            window.base_seq,
            &window.entries,
            req.before_cursor.as_ref(),
            req.max_entries,
            &shell,
        ) {
            Ok(result) => RoutedFrames {
                control_frames: Vec::new(),
                delta_frames: Vec::new(),
                page_frames: vec![shell.wrap(&result)],
            },
            Err(code) => RoutedFrames {
                control_frames: vec![build_error_envelope(
                    env,
                    effective_node_id,
                    code,
                    &format!("session.entries.page failed: {}", code.as_str()),
                )],
                delta_frames: Vec::new(),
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
                    delta_frames: Vec::new(),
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
                    let code = if engine.session_exists(&req.session_id).await {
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
                        delta_frames: Vec::new(),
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
                    let code = if engine.session_exists(&req.session_id).await {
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
                        delta_frames: Vec::new(),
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
                delta_frames: Vec::new(),
                page_frames: vec![shell.wrap(&detail_res)],
            },
            Err(code) => RoutedFrames {
                control_frames: vec![build_error_envelope(
                    env,
                    effective_node_id,
                    code,
                    &format!("session.entry.detail.get failed: {}", code.as_str()),
                )],
                delta_frames: Vec::new(),
                page_frames: Vec::new(),
            },
        }
    }

    fn translate_snapshot(&mut self, env: Envelope, effective_node_id: &str) -> RoutedFrames {
        let Ok(snap) = serde_json::from_value::<SessionSnapshotEvent>(env.payload.clone()) else {
            return RoutedFrames {
                control_frames: vec![env],
                delta_frames: Vec::new(),
                page_frames: Vec::new(),
            };
        };

        let session_id = snap.header.id.clone();
        let is_correlated = env.correlation_id.is_some();
        let had_baseline = self
            .wire_sessions
            .get(&session_id)
            .is_some_and(|ws| ws.has_emitted_baseline);

        // Only clear throttle state and replay ring on the first baseline or an uncorrelated
        // broadcast snapshot. Correlated unicast snapshots (late-joining subscriber or Hub
        // archival pull) MUST NOT jump `wire_seq` or drop `pending_dirty` updates needed by
        // already-subscribed peers sharing this Hub↔Node WebSocket (`ADR 0007 §4.4`).
        let clear_session_stream_state = !had_baseline || !is_correlated;
        if clear_session_stream_state {
            let prefix = format!("{session_id}/");
            self.pending_dirty.retain(|k, _| !k.starts_with(&prefix));
            self.running_throttle.retain(|k, _| !k.starts_with(&prefix));
        }

        let wire_seq = self
            .wire_session_mut(&session_id)
            .stamp_snapshot(snap.seq, is_correlated);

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
                        session_id = %session_id,
                        approval_id = %approval.approval_id,
                        code = code.as_str(),
                        "Skipping pending approval that failed catalog pagination during snapshot"
                    );
                }
            }
        }

        let mut routed = RoutedFrames::default();
        let mut snap_for_wire = snap;
        snap_for_wire.seq = wire_seq;
        match self
            .projector
            .build_catalog_snapshot(&snap_for_wire, &shell)
        {
            Ok(mut cat_snap) => {
                cat_snap.pending_approval_ids = emitted_approval_ids;
                cat_snap.seq = wire_seq;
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
                delta_frames: Vec::new(),
                page_frames: Vec::new(),
            };
        };

        // Record engine seq continuity BEFORE filtering `AffinitiesReplace` or deferring running
        // updates so suppressed deltas advance `last_engine_seq` cleanly while any missed engine
        // delta forces a visible wire seq gap immediately.
        let gap_active = self
            .wire_session_mut(&delta.session_id)
            .observe_engine_delta(delta.seq);

        // Pre-projection O(1) throttle gate (`ADR 0007 §4.4`):
        // Check throttle eligibility BEFORE fetching/cloning any TranscriptEntry or hashing output.
        let mut immediate_raw_ops: Vec<TranscriptDeltaOp> = Vec::with_capacity(delta.ops.len());
        for op in delta.ops {
            if matches!(op, TranscriptDeltaOp::AffinitiesReplace { .. }) {
                // Host-persistence-only; emits 0 wire frames and does NOT advance wire_seq.
                continue;
            }
            if !gap_active {
                if let Some((entry_id, due_at)) =
                    self.check_pre_projection_defer(&delta.session_id, &op, now)
                {
                    let key = format!("{}/{entry_id}", delta.session_id);
                    self.pending_dirty
                        .entry(key)
                        .and_modify(|existing| {
                            if due_at < existing.due_at {
                                existing.due_at = due_at;
                            }
                        })
                        .or_insert_with(|| PendingDirtyEntry {
                            session_id: delta.session_id.clone(),
                            entry_id,
                            coalesce_window_ms: delta.coalesce_window_ms,
                            node_id: Some(effective_node_id.to_string()),
                            due_at,
                        });
                    continue;
                }
            }
            if let Some(eid) = raw_op_entry_id(&op) {
                let key = format!("{}/{eid}", delta.session_id);
                self.pending_dirty.remove(&key);
            }
            immediate_raw_ops.push(op);
        }

        if immediate_raw_ops.is_empty() {
            return RoutedFrames::default();
        }

        // Fetch referenced live entries ONLY for non-deferred ops.
        let mut live_entries: HashMap<String, (TranscriptEntry, u64)> = HashMap::new();
        let mut needed_ids: HashSet<&str> = HashSet::new();
        for op in &immediate_raw_ops {
            if let Some(eid) = raw_op_entry_id(op) {
                needed_ids.insert(eid);
            }
        }
        for eid in needed_ids {
            if let Some(found) = engine
                .session_entry_by_id(&delta.session_id, eid, None)
                .await
            {
                live_entries.insert(eid.to_string(), found);
            }
        }

        // Reserve worst-case wire_seq digit width and multi-batch ID suffix (`-p9999`) during
        // sizing so stamping real contiguous `wire_seq` afterwards can never exceed 256 KiB.
        let sizing_seq = self
            .wire_sessions
            .get(&delta.session_id)
            .map(|ws| ws.current_seq.saturating_add(1_000_000))
            .unwrap_or(1_000_000);
        let sizing_delta = SessionDelta {
            session_id: delta.session_id.clone(),
            seq: sizing_seq,
            coalesce_window_ms: delta.coalesce_window_ms,
            ops: immediate_raw_ops,
        };
        let sizing_shell = EnvelopeShell {
            id: format!("{}-p9999", env.id),
            message_type: "session.delta".to_string(),
            timestamp: env.timestamp.clone(),
            node_id: Some(effective_node_id.to_string()),
            correlation_id: env.correlation_id.clone(),
        };

        let batches = self
            .projector
            .project_catalog_delta(&sizing_delta, &sizing_shell, |eid| {
                live_entries.get(eid).cloned()
            });

        let mut delta_frames = Vec::with_capacity(batches.len());
        for (idx, b) in batches.into_iter().enumerate() {
            if b.ops.is_empty() {
                continue;
            }
            for op in &b.ops {
                self.update_running_throttle_from_catalog_op(&b.session_id, op, now);
            }
            let id_override = if idx == 0 {
                Some(env.id.clone())
            } else {
                Some(format!("{}-p{}", env.id, idx))
            };
            let emitted = self.emit_wire_delta(
                &b.session_id,
                b.coalesce_window_ms,
                Some(effective_node_id.to_string()),
                id_override,
                Some(env.timestamp.clone()),
                b.ops,
            );
            delta_frames.push(emitted);
        }

        RoutedFrames {
            control_frames: Vec::new(),
            delta_frames,
            page_frames: Vec::new(),
        }
    }

    /// O(1) pre-projection check: returns `Some((entry_id, due_at))` when `op` is a pure
    /// running-entry detail growth update inside an active `250 ms` throttle window and carries no
    /// lifecycle, status, file-diff, or portal transition.
    fn check_pre_projection_defer(
        &self,
        session_id: &str,
        op: &TranscriptDeltaOp,
        now: Instant,
    ) -> Option<(String, Instant)> {
        match op {
            TranscriptDeltaOp::ToolCallPatch {
                entry_id,
                title,
                kind,
                status,
                content,
                raw_input,
                raw_output,
                ..
            } => {
                let key = format!("{session_id}/{entry_id}");
                let state = self.running_throttle.get(&key)?;
                let due_at = state.last_emitted_at + self.throttle_window;
                if now >= due_at {
                    return None;
                }
                let TrackedRunningKind::ToolCall {
                    status: prev_status,
                    is_portal_tool,
                } = state.kind
                else {
                    return None;
                };
                // Any lifecycle/status/title/kind/input/diff/portal transition flushes at 0 ms.
                if let Some(new_status) = status {
                    if *new_status != prev_status {
                        return None;
                    }
                }
                if title.is_some() || kind.is_some() || raw_input.is_some() {
                    return None;
                }
                if is_portal_tool && raw_output.is_some() {
                    return None;
                }
                if let Some(blocks) = content {
                    if blocks
                        .iter()
                        .any(|b| matches!(b, ToolCallContent::Diff { .. }))
                    {
                        return None;
                    }
                }
                Some((entry_id.clone(), due_at))
            }
            TranscriptDeltaOp::TextAppend {
                entry_id, field, ..
            } => {
                let key = format!("{session_id}/{entry_id}");
                let state = self.running_throttle.get(&key)?;
                let due_at = state.last_emitted_at + self.throttle_window;
                if now >= due_at {
                    return None;
                }
                match state.kind {
                    TrackedRunningKind::LocalShell if field == "stdout" || field == "stderr" => {
                        Some((entry_id.clone(), due_at))
                    }
                    TrackedRunningKind::Thought if field == "text" => {
                        Some((entry_id.clone(), due_at))
                    }
                    _ => None,
                }
            }
            _ => None,
        }
    }

    fn update_running_throttle_from_catalog_op(
        &mut self,
        session_id: &str,
        op: &CatalogDeltaOp,
        now: Instant,
    ) {
        match op {
            CatalogDeltaOp::EntryAppend { entry } | CatalogDeltaOp::EntryUpdate { entry, .. } => {
                match entry {
                    CatalogEntry::ToolCall {
                        id,
                        status,
                        tool_name,
                        portal,
                        ..
                    } => {
                        let key = format!("{session_id}/{id}");
                        if matches!(status, ToolCallStatus::Pending | ToolCallStatus::InProgress) {
                            self.enforce_throttle_cap();
                            self.running_throttle.insert(
                                key,
                                RunningEntryThrottleState {
                                    kind: TrackedRunningKind::ToolCall {
                                        status: *status,
                                        is_portal_tool: portal.is_some()
                                            || is_portal_tool_name(tool_name.as_deref()),
                                    },
                                    last_emitted_at: now,
                                },
                            );
                        } else {
                            self.running_throttle.remove(&key);
                            self.pending_dirty.remove(&key);
                        }
                    }
                    CatalogEntry::Thought {
                        id, completed_at, ..
                    } => {
                        let key = format!("{session_id}/{id}");
                        if completed_at.is_none() {
                            self.enforce_throttle_cap();
                            self.running_throttle.insert(
                                key,
                                RunningEntryThrottleState {
                                    kind: TrackedRunningKind::Thought,
                                    last_emitted_at: now,
                                },
                            );
                        } else {
                            self.running_throttle.remove(&key);
                            self.pending_dirty.remove(&key);
                        }
                    }
                    CatalogEntry::LocalShell {
                        id,
                        is_running,
                        exit_code,
                        ..
                    } => {
                        let key = format!("{session_id}/{id}");
                        if *is_running && exit_code.is_none() {
                            self.enforce_throttle_cap();
                            self.running_throttle.insert(
                                key,
                                RunningEntryThrottleState {
                                    kind: TrackedRunningKind::LocalShell,
                                    last_emitted_at: now,
                                },
                            );
                        } else {
                            self.running_throttle.remove(&key);
                            self.pending_dirty.remove(&key);
                        }
                    }
                    _ => {}
                }
            }
            CatalogDeltaOp::ToolCallPatch {
                entry_id,
                status,
                tool_name,
                portal,
                ..
            } => {
                let key = format!("{session_id}/{entry_id}");
                let eff_status = status.unwrap_or(ToolCallStatus::InProgress);
                if matches!(
                    eff_status,
                    ToolCallStatus::Pending | ToolCallStatus::InProgress
                ) {
                    let prev_portal = self.running_throttle.get(&key).is_some_and(|st| {
                        matches!(
                            st.kind,
                            TrackedRunningKind::ToolCall {
                                is_portal_tool: true,
                                ..
                            }
                        )
                    });
                    self.enforce_throttle_cap();
                    self.running_throttle.insert(
                        key,
                        RunningEntryThrottleState {
                            kind: TrackedRunningKind::ToolCall {
                                status: eff_status,
                                is_portal_tool: prev_portal
                                    || portal.is_some()
                                    || is_portal_tool_name(tool_name.as_deref()),
                            },
                            last_emitted_at: now,
                        },
                    );
                } else {
                    self.running_throttle.remove(&key);
                    self.pending_dirty.remove(&key);
                }
            }
            CatalogDeltaOp::ThoughtPatch {
                entry_id,
                completed_at,
                ..
            } => {
                let key = format!("{session_id}/{entry_id}");
                if completed_at.is_none() {
                    self.enforce_throttle_cap();
                    self.running_throttle.insert(
                        key,
                        RunningEntryThrottleState {
                            kind: TrackedRunningKind::Thought,
                            last_emitted_at: now,
                        },
                    );
                } else {
                    self.running_throttle.remove(&key);
                    self.pending_dirty.remove(&key);
                }
            }
            CatalogDeltaOp::LocalShellPatch {
                entry_id,
                is_running,
                exit_code,
                ..
            } => {
                let key = format!("{session_id}/{entry_id}");
                if *is_running == Some(true) && exit_code.is_none() {
                    self.enforce_throttle_cap();
                    self.running_throttle.insert(
                        key,
                        RunningEntryThrottleState {
                            kind: TrackedRunningKind::LocalShell,
                            last_emitted_at: now,
                        },
                    );
                } else {
                    self.running_throttle.remove(&key);
                    self.pending_dirty.remove(&key);
                }
            }
            CatalogDeltaOp::EntryFinalize { entry_id, .. } => {
                let key = format!("{session_id}/{entry_id}");
                self.running_throttle.remove(&key);
                self.pending_dirty.remove(&key);
            }
            _ => {}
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
                delta_frames: Vec::new(),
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
                delta_frames: Vec::new(),
                page_frames: Vec::new(),
            },
            Err(code) => RoutedFrames {
                control_frames: vec![build_error_envelope(
                    &env,
                    effective_node_id,
                    code,
                    &format!("failed paginating approval.requested: {}", code.as_str()),
                )],
                delta_frames: Vec::new(),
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
                delta_frames: Vec::new(),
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
                delta_frames: Vec::new(),
                page_frames: Vec::new(),
            };
        }
        RoutedFrames {
            control_frames: Vec::new(),
            delta_frames: Vec::new(),
            page_frames: vec![shell.wrap(&projected)],
        }
    }
}

fn is_portal_tool_name(name: Option<&str>) -> bool {
    matches!(
        name,
        Some(
            "polyglot_create_session"
                | "polyglot_send_to_session"
                | "polyglot_read_session"
                | "polyglot_read_session_diffs"
                | "polyglot_branch_fanout"
                | "polyglot_branch_peek"
                | "polyglot_branch_return"
        )
    )
}

fn raw_op_entry_id(op: &TranscriptDeltaOp) -> Option<&str> {
    match op {
        TranscriptDeltaOp::EntryAppend { entry } => Some(acpd_core::reducer::entry_id_of(entry)),
        TranscriptDeltaOp::EntryUpdate { entry_id, .. }
        | TranscriptDeltaOp::TextAppend { entry_id, .. }
        | TranscriptDeltaOp::EntryFinalize { entry_id, .. }
        | TranscriptDeltaOp::ToolCallPatch { entry_id, .. } => Some(entry_id.as_str()),
        _ => None,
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
