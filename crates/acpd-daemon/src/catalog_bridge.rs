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

#[cfg(test)]
mod tests {
    use super::*;
    use acpd_core::acp::{ContentBlock, ToolCallContent, ToolCallStatus};
    use acpd_core::engine::EngineConfig;
    use acpd_core::hub::CatalogSessionSnapshot;

    /// Strict client-rule receiver mirroring `polyglot_core`'s `SessionSyncTracker.ingestDelta`:
    /// - `seq == last_seq + 1`: accept and apply ops
    /// - `seq <= last_seq`: duplicate (drop, count as duplicate)
    /// - `seq > last_seq + 1`: gap (count as resync trigger)
    struct StrictClientSyncReceiver {
        last_seq: u64,
        resync_requests: usize,
        duplicate_drops: usize,
        prose_by_id: HashMap<String, String>,
        tool_status_by_id: HashMap<String, ToolCallStatus>,
        tool_detail_bytes_by_id: HashMap<String, u64>,
    }

    impl StrictClientSyncReceiver {
        fn new() -> Self {
            Self {
                last_seq: 0,
                resync_requests: 0,
                duplicate_drops: 0,
                prose_by_id: HashMap::new(),
                tool_status_by_id: HashMap::new(),
                tool_detail_bytes_by_id: HashMap::new(),
            }
        }

        fn apply_envelope(&mut self, env: &Envelope) {
            match env.message_type.as_str() {
                "session.snapshot" => {
                    let snap: CatalogSessionSnapshot =
                        serde_json::from_value(env.payload.clone()).expect("decode catalog snap");
                    self.last_seq = snap.seq;
                    self.prose_by_id.clear();
                    self.tool_status_by_id.clear();
                    self.tool_detail_bytes_by_id.clear();
                    for entry in snap.entries {
                        self.record_entry(entry);
                    }
                }
                "session.delta" => {
                    let delta: CatalogSessionDelta =
                        serde_json::from_value(env.payload.clone()).expect("decode catalog delta");
                    if delta.seq <= self.last_seq {
                        self.duplicate_drops += 1;
                        return;
                    }
                    if delta.seq != self.last_seq + 1 {
                        self.resync_requests += 1;
                        return;
                    }
                    self.last_seq = delta.seq;
                    for op in delta.ops {
                        match op {
                            CatalogDeltaOp::EntryAppend { entry }
                            | CatalogDeltaOp::EntryUpdate { entry, .. } => {
                                self.record_entry(entry);
                            }
                            CatalogDeltaOp::TextAppend {
                                entry_id, delta, ..
                            } => {
                                self.prose_by_id
                                    .entry(entry_id)
                                    .or_default()
                                    .push_str(&delta);
                            }
                            CatalogDeltaOp::ToolCallPatch {
                                entry_id,
                                status,
                                details,
                                ..
                            } => {
                                if let Some(st) = status {
                                    self.tool_status_by_id.insert(entry_id.clone(), st);
                                }
                                if let Some(det) = details {
                                    let total: u64 = det.iter().map(|d| d.byte_size).sum();
                                    self.tool_detail_bytes_by_id.insert(entry_id, total);
                                }
                            }
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
        }

        fn record_entry(&mut self, entry: CatalogEntry) {
            match entry {
                CatalogEntry::UserPrompt { id, text, .. }
                | CatalogEntry::AssistantMessage { id, text, .. } => {
                    self.prose_by_id.insert(id, text);
                }
                CatalogEntry::ToolCall {
                    id,
                    status,
                    details,
                    ..
                } => {
                    self.tool_status_by_id.insert(id.clone(), status);
                    let total: u64 = details.iter().map(|d| d.byte_size).sum();
                    self.tool_detail_bytes_by_id.insert(id, total);
                }
                _ => {}
            }
        }
    }

    async fn make_test_engine(node_id: &str) -> AcpdEngine {
        AcpdEngine::new(EngineConfig {
            node_id: node_id.to_string(),
            node_name: "Synthetic Node".to_string(),
            ..Default::default()
        })
        .await
        .expect("engine")
    }

    #[tokio::test]
    async fn strict_last_plus_one_receiver_handles_tool_spam_affinities_and_oversized_split_with_zero_resyncs(
    ) {
        let engine = make_test_engine("node-seq-test").await;
        let sid = "sess-seq-1";
        let ts = now_rfc3339();

        let make_tool_entry =
            |status: ToolCallStatus, output_text: &str| TranscriptEntry::ToolCall {
                id: "tc-run-1".to_string(),
                timestamp: ts.clone(),
                tool_call_id: "call-1".to_string(),
                title: "cargo test".to_string(),
                kind: Some("execute".to_string()),
                status,
                content: vec![ToolCallContent::Content {
                    content: ContentBlock::Text {
                        text: output_text.to_string(),
                    },
                }],
                locations: Vec::new(),
                raw_input: Some(json!({"cmd": "cargo test"})),
                raw_output: None,
                agent_id: Some("agy".to_string()),
                branch_id: None,
                subagent_id: None,
                detached: false,
                detached_at_epoch: None,
                turn_meta: None,
            };

        let hydrate_entries = |entries: Vec<TranscriptEntry>, seq: u64| {
            Envelope::new(
                format!("h-{seq}"),
                "session.hydrate",
                now_rfc3339(),
                json!({
                    "sessionId": sid,
                    "agentId": "agy",
                    "workspacePath": "/tmp/synth-ws",
                    "title": "Seq Continuity Session",
                    "initialSeq": seq,
                    "entries": entries
                }),
            )
        };

        engine
            .handle_envelope(hydrate_entries(
                vec![TranscriptEntry::UserPrompt {
                    id: "u-0".to_string(),
                    timestamp: ts.clone(),
                    text: "run tests".to_string(),
                    attachments: Vec::new(),
                    invoked_skill_label: None,
                    compat_notice: None,
                    sender_device_name: None,
                    is_steered: false,
                    source_session_id: None,
                    source_session_title: None,
                    delegation_depth: None,
                    branch_id: None,
                    detached: false,
                    detached_at_epoch: None,
                    turn_meta: None,
                }],
                5,
            ))
            .await;

        let mut bridge = DaemonCatalogBridge::with_throttle_window(Duration::from_millis(250));
        let mut client = StrictClientSyncReceiver::new();
        let t0 = Instant::now();

        // 0. Baseline snapshot at seq 5 directly from engine.
        let mut rx = engine.subscribe_events();
        engine
            .handle_envelope(Envelope::new(
                "sub-init",
                "session.subscribe",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let snap_env = loop {
            let ev = rx.recv().await.expect("engine broadcast");
            if ev.message_type == "session.snapshot" {
                break ev;
            }
        };
        let snap_routed = bridge
            .translate_outbound(&engine, snap_env, "node-seq-test", t0)
            .await;
        for f in snap_routed.page_frames {
            client.apply_envelope(&f);
        }
        assert_eq!(client.last_seq, 5);

        // 1. Rapid tool spam (10 chunks within 250ms) + interleaved AffinitiesReplace-only delta.
        let make_patch_env = |engine_seq: u64, status: ToolCallStatus, chunk: &str| {
            Envelope::new(
                format!("d-{engine_seq}"),
                "session.delta",
                now_rfc3339(),
                serde_json::to_value(SessionDelta {
                    session_id: sid.to_string(),
                    seq: engine_seq,
                    coalesce_window_ms: 50,
                    ops: vec![TranscriptDeltaOp::ToolCallPatch {
                        entry_id: "tc-run-1".to_string(),
                        tool_call_id: "call-1".to_string(),
                        title: None,
                        kind: None,
                        status: Some(status),
                        content: Some(vec![ToolCallContent::Content {
                            content: ContentBlock::Text {
                                text: chunk.to_string(),
                            },
                        }]),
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

        // 1. Live EntryAppend starts an InProgress tool call at t0 + 15ms (wire_seq 6),
        // followed by 10 rapid ToolCallPatch spam chunks inside the 250ms throttle window.
        let append_tool_env = Envelope::new(
            "d-6",
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(SessionDelta {
                session_id: sid.to_string(),
                seq: 6,
                coalesce_window_ms: 50,
                ops: vec![TranscriptDeltaOp::EntryAppend {
                    entry: make_tool_entry(ToolCallStatus::InProgress, "line-0\n"),
                }],
            })
            .unwrap(),
        );
        let append_routed = bridge
            .translate_outbound(
                &engine,
                append_tool_env,
                "node-seq-test",
                t0 + Duration::from_millis(15),
            )
            .await;
        assert_eq!(append_routed.delta_frames.len(), 1);
        client.apply_envelope(&append_routed.delta_frames[0]);
        assert_eq!(client.last_seq, 6, "running EntryAppend emits wire_seq 6");

        let mut running_text = "line-0\n".to_string();
        for i in 1..=10u64 {
            running_text.push_str(&format!("line-{i}\n"));
            let r = bridge
                .translate_outbound(
                    &engine,
                    make_patch_env(6 + i, ToolCallStatus::InProgress, &running_text),
                    "node-seq-test",
                    t0 + Duration::from_millis(15 + i * 15),
                )
                .await;
            assert!(
                r.delta_frames.is_empty(),
                "spam chunk #{i} inside 250ms window must coalesce pre-projection without emitting"
            );
            assert_eq!(client.last_seq, 6);
        }

        // AffinitiesReplace-only delta emits 0 wire frames and must NOT create a seq gap.
        let aff_env = Envelope::new(
            "d-aff",
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(SessionDelta {
                session_id: sid.to_string(),
                seq: 17,
                coalesce_window_ms: 0,
                ops: vec![TranscriptDeltaOp::AffinitiesReplace {
                    provider_affinities: Default::default(),
                    acp_session_id: None,
                }],
            })
            .unwrap(),
        );
        let aff_routed = bridge
            .translate_outbound(
                &engine,
                aff_env,
                "node-seq-test",
                t0 + Duration::from_millis(180),
            )
            .await;
        assert!(aff_routed.delta_frames.is_empty());

        // Populate engine with the latest accumulated tool output before the 250ms timer fires
        // so flush_due_throttled projects the latest live state ONCE at wire_seq 7.
        engine
            .handle_envelope(hydrate_entries(
                vec![make_tool_entry(ToolCallStatus::InProgress, &running_text)],
                17,
            ))
            .await;
        let flushed = bridge
            .flush_due_throttled(&engine, t0 + Duration::from_millis(265))
            .await;
        assert_eq!(flushed.len(), 1);
        for f in flushed {
            client.apply_envelope(&f);
        }
        assert_eq!(client.last_seq, 7);
        assert!(bridge.next_throttle_deadline().is_none());

        // 2. Oversized prose EntryAppend (> 520 KiB) splits into >= 3 wire frames, EACH with a
        // strictly contiguous wire_seq (8, 9, 10, ...), so strict client receives zero duplicates
        // and reconstructs the exact full prose!
        let big_prose = "中文测试prose-".repeat(40_000); // ~640 KiB UTF-8
        let big_entry = TranscriptEntry::AssistantMessage {
            id: "asst-big-1".to_string(),
            timestamp: ts.clone(),
            text: big_prose.clone(),
            is_streaming: false,
            message_id: None,
            agent_id: Some("agy".to_string()),
            model_id: None,
            model_label: None,
            turn_usage: None,
            turn_duration_ms: None,
            branch_id: None,
            subagent_id: None,
            detached: false,
            detached_at_epoch: None,
            summary_of_branch_id: None,
            landed_by: None,
            merge_group_id: None,
            landed_trace: Vec::new(),
            turn_meta: None,
        };
        let split_env = Envelope::new(
            "d-big",
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(SessionDelta {
                session_id: sid.to_string(),
                seq: 18,
                coalesce_window_ms: 0,
                ops: vec![TranscriptDeltaOp::EntryAppend {
                    entry: big_entry.clone(),
                }],
            })
            .unwrap(),
        );
        let split_routed = bridge
            .translate_outbound(
                &engine,
                split_env,
                "node-seq-test",
                t0 + Duration::from_millis(300),
            )
            .await;
        assert!(
            split_routed.delta_frames.len() >= 3,
            "640 KiB prose must split across >= 3 frames, got {}",
            split_routed.delta_frames.len()
        );
        for f in &split_routed.delta_frames {
            assert!(
                serde_json::to_vec(f).unwrap().len() <= MAX_WIRE_PAGE_BYTES,
                "every split delta frame must be <= 256 KiB"
            );
            client.apply_envelope(f);
        }

        // 3. Tool completion flushes immediately at 0 ms with next contiguous wire_seq.
        let final_text = format!("{running_text}done!\n");
        engine
            .handle_envelope(hydrate_entries(
                vec![
                    make_tool_entry(ToolCallStatus::Completed, &final_text),
                    big_entry,
                ],
                19,
            ))
            .await;
        let done_routed = bridge
            .translate_outbound(
                &engine,
                make_patch_env(19, ToolCallStatus::Completed, &final_text),
                "node-seq-test",
                t0 + Duration::from_millis(310),
            )
            .await;
        assert_eq!(done_routed.delta_frames.len(), 1);
        client.apply_envelope(&done_routed.delta_frames[0]);

        // Assert zero resyncs, zero duplicate drops, and exact state parity!
        assert_eq!(
            client.resync_requests, 0,
            "strict client must trigger 0 resyncs"
        );
        assert_eq!(
            client.duplicate_drops, 0,
            "strict client must drop 0 duplicates"
        );
        assert_eq!(
            client.prose_by_id.get("asst-big-1").map(String::as_str),
            Some(big_prose.as_str()),
            "oversized multi-frame prose must reconstruct byte-for-byte"
        );
        assert_eq!(
            client.tool_status_by_id.get("tc-run-1"),
            Some(&ToolCallStatus::Completed)
        );
        let expected_input_bytes = serde_json::to_string(&json!({"cmd": "cargo test"}))
            .unwrap()
            .len() as u64;
        assert_eq!(
            client.tool_detail_bytes_by_id.get("tc-run-1"),
            Some(&(expected_input_bytes + final_text.len() as u64))
        );

        // 4. Same-connection subscribe(fromSeq=6) replays contiguous wire frames from the ring,
        // whereas a brand-new bridge (reconnect / daemon restart) strips fromSeq to force snapshot.
        let sub_req = Envelope::new(
            "sub-replay-1",
            "session.subscribe",
            now_rfc3339(),
            json!({ "sessionId": sid, "fromSeq": 6 }),
        );
        match bridge
            .handle_inbound(&engine, sub_req.clone(), "node-seq-test")
            .await
        {
            InboundDisposition::Handled(routed) => {
                assert_eq!(routed.control_frames[0].message_type, "ack");
                assert_eq!(routed.control_frames[0].payload["status"], "replayed");
                let replayed_seqs: Vec<u64> = routed
                    .delta_frames
                    .iter()
                    .map(|f| f.payload["seq"].as_u64().unwrap())
                    .collect();
                let expected_seqs: Vec<u64> = (7..=client.last_seq).collect();
                assert_eq!(replayed_seqs, expected_seqs);
            }
            other => panic!("expected same-connection wire replay, got {other:?}"),
        }

        let mut restarted_bridge = DaemonCatalogBridge::new();
        match restarted_bridge
            .handle_inbound(&engine, sub_req, "node-seq-test")
            .await
        {
            InboundDisposition::ForwardToEngine(forwarded) => {
                assert!(
                    forwarded.payload.get("fromSeq").is_none(),
                    "fresh/restarted bridge must strip stale fromSeq to force baseline snapshot"
                );
            }
            other => panic!("expected fallback to engine snapshot, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn late_joiner_subscribe_and_correlated_snapshot_preserve_existing_subscriber_wire_seq_and_dirty_flush(
    ) {
        let engine = make_test_engine("node-multi-sub").await;
        let sid = "sess-multi-sub-1";
        let ts = now_rfc3339();

        let make_tool_entry = |output_text: &str| TranscriptEntry::ToolCall {
            id: "tc-live-1".to_string(),
            timestamp: ts.clone(),
            tool_call_id: "call-live-1".to_string(),
            title: "cargo check".to_string(),
            kind: Some("execute".to_string()),
            status: ToolCallStatus::InProgress,
            content: vec![ToolCallContent::Content {
                content: ContentBlock::Text {
                    text: output_text.to_string(),
                },
            }],
            locations: Vec::new(),
            raw_input: Some(json!({"cmd": "cargo check"})),
            raw_output: None,
            agent_id: Some("agy".to_string()),
            branch_id: None,
            subagent_id: None,
            detached: false,
            detached_at_epoch: None,
            turn_meta: None,
        };

        let hydrate = |entries: Vec<TranscriptEntry>, seq: u64| {
            Envelope::new(
                format!("hyd-{seq}"),
                "session.hydrate",
                now_rfc3339(),
                json!({
                    "sessionId": sid,
                    "agentId": "agy",
                    "workspacePath": "/tmp/synth-ws",
                    "title": "Multi Subscriber Session",
                    "initialSeq": seq,
                    "entries": entries,
                }),
            )
        };
        engine
            .handle_envelope(hydrate(
                vec![TranscriptEntry::UserPrompt {
                    id: "u-0".to_string(),
                    timestamp: ts.clone(),
                    text: "start".to_string(),
                    attachments: Vec::new(),
                    invoked_skill_label: None,
                    compat_notice: None,
                    sender_device_name: None,
                    is_steered: false,
                    source_session_id: None,
                    source_session_title: None,
                    delegation_depth: None,
                    branch_id: None,
                    detached: false,
                    detached_at_epoch: None,
                    turn_meta: None,
                }],
                5,
            ))
            .await;

        let mut bridge = DaemonCatalogBridge::with_throttle_window(Duration::from_millis(250));
        let mut client_a = StrictClientSyncReceiver::new();
        let mut client_b = StrictClientSyncReceiver::new();
        let t0 = Instant::now();

        // Client A baseline snapshot at wire_seq 5.
        let mut rx = engine.subscribe_events();
        engine
            .handle_envelope(Envelope::new(
                "sub-a",
                "session.subscribe",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let snap_a = loop {
            let ev = rx.recv().await.expect("engine broadcast");
            if ev.message_type == "session.snapshot" {
                break ev;
            }
        };
        let routed_a = bridge
            .translate_outbound(&engine, snap_a, "node-multi-sub", t0)
            .await;
        for f in routed_a.page_frames {
            client_a.apply_envelope(&f);
        }
        assert_eq!(client_a.last_seq, 5);

        // Live InProgress tool starts at wire_seq 6, then spam patch buffers in pending_dirty.
        let r6 = bridge
            .translate_outbound(
                &engine,
                Envelope::new(
                    "d-6",
                    "session.delta",
                    now_rfc3339(),
                    serde_json::to_value(SessionDelta {
                        session_id: sid.to_string(),
                        seq: 6,
                        coalesce_window_ms: 50,
                        ops: vec![TranscriptDeltaOp::EntryAppend {
                            entry: make_tool_entry("chunk-0\n"),
                        }],
                    })
                    .unwrap(),
                ),
                "node-multi-sub",
                t0 + Duration::from_millis(10),
            )
            .await;
        client_a.apply_envelope(&r6.delta_frames[0]);
        assert_eq!(client_a.last_seq, 6);

        // Contiguous throttled spam chunks advance engine_seq from 7..=24 inside the 250ms window
        // while wire_seq stays at 6 (creating real engine_seq vs wire_seq drift without dropping
        // any engine delta).
        for engine_seq in 7..=24u64 {
            let spam = bridge
                .translate_outbound(
                    &engine,
                    Envelope::new(
                        format!("d-spam-{engine_seq}"),
                        "session.delta",
                        now_rfc3339(),
                        serde_json::to_value(SessionDelta {
                            session_id: sid.to_string(),
                            seq: engine_seq,
                            coalesce_window_ms: 50,
                            ops: vec![TranscriptDeltaOp::ToolCallPatch {
                                entry_id: "tc-live-1".to_string(),
                                tool_call_id: "call-live-1".to_string(),
                                title: None,
                                kind: None,
                                status: Some(ToolCallStatus::InProgress),
                                content: Some(vec![ToolCallContent::Content {
                                    content: ContentBlock::Text {
                                        text: format!("chunk-0\nchunk-{engine_seq}\n"),
                                    },
                                }]),
                                locations: None,
                                raw_input: None,
                                raw_output: None,
                                terminal_exit_code: None,
                                terminal_meta_id: None,
                                terminal_output_delta: None,
                            }],
                        })
                        .unwrap(),
                    ),
                    "node-multi-sub",
                    t0 + Duration::from_millis(10 + engine_seq * 2),
                )
                .await;
            assert!(spam.delta_frames.is_empty());
        }

        // Client B joins with stale fromSeq=0 (NeedSnapshot) while engine_seq has drifted to 24.
        let sub_b = Envelope::new(
            "sub-b",
            "session.subscribe",
            now_rfc3339(),
            json!({ "sessionId": sid, "fromSeq": 0 }),
        );
        match bridge
            .handle_inbound(&engine, sub_b, "node-multi-sub")
            .await
        {
            InboundDisposition::ForwardToEngine(fwd) => {
                assert!(fwd.payload.get("fromSeq").is_none());
            }
            other => panic!("expected NeedSnapshot forward, got {other:?}"),
        }

        // Engine emits a correlated unicast snapshot for Client B at drifted engine_seq = 24.
        engine
            .handle_envelope(hydrate(vec![make_tool_entry("chunk-0\nchunk-24\n")], 24))
            .await;
        let mut rx_b = engine.subscribe_events();
        engine
            .handle_envelope(Envelope::new(
                "sub-b-corr",
                "session.subscribe",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let mut snap_b = loop {
            let ev = rx_b.recv().await.expect("engine broadcast");
            if ev.message_type == "session.snapshot" {
                break ev;
            }
        };
        snap_b.correlation_id = Some("sub-b-corr".to_string());
        let routed_b = bridge
            .translate_outbound(
                &engine,
                snap_b,
                "node-multi-sub",
                t0 + Duration::from_millis(50),
            )
            .await;
        // Correlated snapshot is unicast to Client B ONLY and MUST keep current wire_seq = 6!
        client_b.apply_envelope(&routed_b.page_frames[0]);
        assert_eq!(client_b.last_seq, 6);

        // Throttle timer fires at t0 + 260ms: pending_dirty was NOT wiped and emits wire_seq = 7
        // for BOTH Client A and Client B with zero sequence gaps!
        let flushed = bridge
            .flush_due_throttled(&engine, t0 + Duration::from_millis(260))
            .await;
        assert_eq!(flushed.len(), 1);
        client_a.apply_envelope(&flushed[0]);
        client_b.apply_envelope(&flushed[0]);
        assert_eq!(client_a.last_seq, 7);
        assert_eq!(client_b.last_seq, 7);
        assert_eq!(client_a.resync_requests, 0);
        assert_eq!(client_b.resync_requests, 0);
        assert_eq!(client_a.duplicate_drops, 0);
        assert_eq!(client_b.duplicate_drops, 0);
    }

    #[tokio::test]
    async fn bounded_window_session_entries_page_paginates_multi_window_and_oversized_utf8_prose() {
        let engine = make_test_engine("node-window-page").await;
        let sid = "sess-window-1";
        let ts = now_rfc3339();

        // Build 12 entries where entry #5 is a ~300 KiB multi-byte UTF-8 assistant message
        // that exceeds a single 256 KiB page, exercising both window_base_seq > 0 and textEndByte.
        let big_text = "多字节分页测试-".repeat(13_000); // ~312 KiB UTF-8
        let mut entries = Vec::new();
        for i in 0..12usize {
            if i == 5 {
                entries.push(TranscriptEntry::AssistantMessage {
                    id: format!("e-{i}"),
                    timestamp: ts.clone(),
                    text: big_text.clone(),
                    is_streaming: false,
                    message_id: None,
                    agent_id: Some("agy".to_string()),
                    model_id: None,
                    model_label: None,
                    turn_usage: None,
                    turn_duration_ms: None,
                    branch_id: None,
                    subagent_id: None,
                    detached: false,
                    detached_at_epoch: None,
                    summary_of_branch_id: None,
                    landed_by: None,
                    merge_group_id: None,
                    landed_trace: Vec::new(),
                    turn_meta: None,
                });
            } else {
                entries.push(TranscriptEntry::UserPrompt {
                    id: format!("e-{i}"),
                    timestamp: ts.clone(),
                    text: format!("prompt-{i}"),
                    attachments: Vec::new(),
                    invoked_skill_label: None,
                    compat_notice: None,
                    sender_device_name: None,
                    is_steered: false,
                    source_session_id: None,
                    source_session_title: None,
                    delegation_depth: None,
                    branch_id: None,
                    detached: false,
                    detached_at_epoch: None,
                    turn_meta: None,
                });
            }
        }
        engine
            .handle_envelope(Envelope::new(
                "hyd-win",
                "session.hydrate",
                now_rfc3339(),
                json!({
                    "sessionId": sid,
                    "agentId": "agy",
                    "workspacePath": "/tmp/synth-ws",
                    "title": "Window Pagination Session",
                    "initialSeq": 12,
                    "entries": entries,
                }),
            ))
            .await;

        let mut bridge = DaemonCatalogBridge::new();
        let mut cursor: Option<acpd_core::hub::CatalogPageCursor> = None;
        let mut pages_fetched = 0usize;
        let mut seen_ids_in_order: Vec<(u64, String)> = Vec::new();
        let mut big_chunks: Vec<(u64, String)> = Vec::new();

        loop {
            let req = Envelope::new(
                format!("pg-{pages_fetched}"),
                "session.entries.page",
                now_rfc3339(),
                json!({
                    "nodeId": "node-window-page",
                    "sessionId": sid,
                    "beforeCursor": cursor,
                    "maxEntries": 3,
                }),
            );
            let routed = match bridge
                .handle_inbound(&engine, req, "node-window-page")
                .await
            {
                InboundDisposition::Handled(r) => r,
                other => panic!("expected Handled page response, got {other:?}"),
            };
            assert_eq!(routed.page_frames.len(), 1);
            let wire_len = serde_json::to_vec(&routed.page_frames[0]).unwrap().len();
            assert!(
                wire_len <= MAX_WIRE_PAGE_BYTES,
                "page #{pages_fetched} exceeded 256 KiB: {wire_len}"
            );
            let page: acpd_core::hub::SessionEntriesPageResult =
                serde_json::from_value(routed.page_frames[0].payload.clone()).unwrap();
            assert_eq!(page.total_entry_count, 12);
            pages_fetched += 1;

            for e in page.entries {
                match e {
                    CatalogEntry::AssistantMessage {
                        id,
                        seq,
                        text,
                        text_slice,
                        ..
                    } => {
                        big_chunks.push((text_slice.offset_bytes, text));
                        if !seen_ids_in_order.iter().any(|(_, seen)| seen == &id) {
                            seen_ids_in_order.push((seq, id));
                        }
                    }
                    CatalogEntry::UserPrompt { id, seq, .. } => {
                        seen_ids_in_order.push((seq, id));
                    }
                    other => panic!("unexpected entry kind: {other:?}"),
                }
            }

            if !page.has_more_before {
                assert!(page.next_before_cursor.is_none());
                break;
            }
            cursor = page.next_before_cursor;
            assert!(cursor.is_some());
            assert!(pages_fetched < 20, "pagination loop must terminate");
        }

        assert!(
            pages_fetched >= 5,
            "expected multi-window pagination with maxEntries=3 + sliced entry, got {pages_fetched}"
        );
        seen_ids_in_order.sort_by_key(|(seq, _)| *seq);
        let expected_ids: Vec<(u64, String)> = (0..12u64).map(|i| (i, format!("e-{i}"))).collect();
        assert_eq!(seen_ids_in_order, expected_ids);

        assert!(big_chunks.len() >= 2, "312 KiB prose must span >= 2 pages");
        big_chunks.sort_by_key(|(off, _)| *off);
        let reassembled: String = big_chunks.into_iter().map(|(_, s)| s).collect();
        assert_eq!(reassembled, big_text);

        // Out-of-bounds cursor must be rejected cleanly with invalid_cursor.
        let bad_req = Envelope::new(
            "pg-bad",
            "session.entries.page",
            now_rfc3339(),
            json!({
                "nodeId": "node-window-page",
                "sessionId": sid,
                "beforeCursor": { "entrySeq": 999, "textEndByte": null },
            }),
        );
        match bridge
            .handle_inbound(&engine, bad_req, "node-window-page")
            .await
        {
            InboundDisposition::Handled(r) => {
                assert_eq!(r.control_frames[0].message_type, "error");
                assert_eq!(r.control_frames[0].payload["code"], "invalid_cursor");
            }
            other => panic!("expected invalid_cursor error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn dropped_engine_delta_surfaces_wire_seq_gap_and_recovers_full_prose_after_resync() {
        let engine = make_test_engine("node-gap-a").await;
        let sid = "sess-gap-a";
        let ts = now_rfc3339();

        let make_user = |id: &str, text: &str| TranscriptEntry::UserPrompt {
            id: id.to_string(),
            timestamp: ts.clone(),
            text: text.to_string(),
            attachments: Vec::new(),
            invoked_skill_label: None,
            compat_notice: None,
            sender_device_name: None,
            is_steered: false,
            source_session_id: None,
            source_session_title: None,
            delegation_depth: None,
            branch_id: None,
            detached: false,
            detached_at_epoch: None,
            turn_meta: None,
        };
        let make_asst = |id: &str, text: &str| TranscriptEntry::AssistantMessage {
            id: id.to_string(),
            timestamp: ts.clone(),
            text: text.to_string(),
            is_streaming: false,
            message_id: None,
            agent_id: Some("agy".to_string()),
            model_id: None,
            model_label: None,
            turn_usage: None,
            turn_duration_ms: None,
            branch_id: None,
            subagent_id: None,
            detached: false,
            detached_at_epoch: None,
            summary_of_branch_id: None,
            landed_by: None,
            merge_group_id: None,
            landed_trace: Vec::new(),
            turn_meta: None,
        };
        let hydrate = |entries: Vec<TranscriptEntry>, seq: u64| {
            Envelope::new(
                format!("hyd-a-{seq}"),
                "session.hydrate",
                now_rfc3339(),
                json!({
                    "sessionId": sid,
                    "agentId": "agy",
                    "workspacePath": "/tmp/synth-ws",
                    "title": "Gap Recovery Session",
                    "initialSeq": seq,
                    "entries": entries,
                }),
            )
        };

        let u0 = make_user("u-0", "initial prompt");
        let a1 = make_asst("a-1", "first reply");
        let a2 = make_asst("a-2", "dropped middle reply");
        let a3 = make_asst("a-3", "third reply");
        let a4 = make_asst("a-4", "post-resync reply");

        engine.handle_envelope(hydrate(vec![u0.clone()], 5)).await;

        let mut bridge = DaemonCatalogBridge::new();
        let mut client = StrictClientSyncReceiver::new();
        let t0 = Instant::now();

        // Baseline snapshot at engine_seq = 5.
        let mut rx = engine.subscribe_events();
        engine
            .handle_envelope(Envelope::new(
                "sub-init-a",
                "session.subscribe",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let snap5 = loop {
            let ev = rx.recv().await.expect("engine broadcast");
            if ev.message_type == "session.snapshot" {
                break ev;
            }
        };
        for f in bridge
            .translate_outbound(&engine, snap5, "node-gap-a", t0)
            .await
            .page_frames
        {
            client.apply_envelope(&f);
        }
        assert_eq!(client.resync_requests, 0);

        // Engine delta seq = 6 arrives cleanly.
        let d6 = Envelope::new(
            "d-6",
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(SessionDelta {
                session_id: sid.to_string(),
                seq: 6,
                coalesce_window_ms: 0,
                ops: vec![TranscriptDeltaOp::EntryAppend { entry: a1.clone() }],
            })
            .unwrap(),
        );
        for f in bridge
            .translate_outbound(&engine, d6, "node-gap-a", t0 + Duration::from_millis(10))
            .await
            .delta_frames
        {
            client.apply_envelope(&f);
        }
        assert_eq!(client.resync_requests, 0);
        assert_eq!(
            client.prose_by_id.get("a-1").map(String::as_str),
            Some("first reply")
        );

        // Engine advances through seq = 7 (a-2) and seq = 8 (a-3), but delta(7) is DROPPED
        // before reaching the bridge (simulating broadcast RecvError::Lagged).
        engine
            .handle_envelope(hydrate(
                vec![u0.clone(), a1.clone(), a2.clone(), a3.clone()],
                8,
            ))
            .await;
        let d8 = Envelope::new(
            "d-8",
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(SessionDelta {
                session_id: sid.to_string(),
                seq: 8,
                coalesce_window_ms: 0,
                ops: vec![TranscriptDeltaOp::EntryAppend { entry: a3.clone() }],
            })
            .unwrap(),
        );
        for f in bridge
            .translate_outbound(&engine, d8, "node-gap-a", t0 + Duration::from_millis(20))
            .await
            .delta_frames
        {
            client.apply_envelope(&f);
        }

        assert!(
            client.resync_requests >= 1,
            "strict last+1 receiver MUST request resync when an intermediate engine delta was dropped"
        );

        // Receiver performs resync using its last known wire seq.
        let resync_sub = Envelope::new(
            "sub-resync-a",
            "session.subscribe",
            now_rfc3339(),
            json!({ "sessionId": sid, "fromSeq": client.last_seq }),
        );
        let forwarded = match bridge
            .handle_inbound(&engine, resync_sub, "node-gap-a")
            .await
        {
            InboundDisposition::ForwardToEngine(env) => env,
            other => panic!("resync after gap must fall back to engine snapshot, got {other:?}"),
        };
        let mut rx_resync = engine.subscribe_events();
        engine.handle_envelope(forwarded).await;
        let fresh_snap = loop {
            let ev = rx_resync.recv().await.expect("engine broadcast");
            if ev.message_type == "session.snapshot" {
                break ev;
            }
        };
        for f in bridge
            .translate_outbound(
                &engine,
                fresh_snap,
                "node-gap-a",
                t0 + Duration::from_millis(30),
            )
            .await
            .page_frames
        {
            client.apply_envelope(&f);
        }

        assert_eq!(
            client.prose_by_id.get("u-0").map(String::as_str),
            Some("initial prompt")
        );
        assert_eq!(
            client.prose_by_id.get("a-1").map(String::as_str),
            Some("first reply")
        );
        assert_eq!(
            client.prose_by_id.get("a-2").map(String::as_str),
            Some("dropped middle reply")
        );
        assert_eq!(
            client.prose_by_id.get("a-3").map(String::as_str),
            Some("third reply")
        );

        // Subsequent contiguous delta(9) applies cleanly without triggering extra resyncs.
        let resyncs_before_d9 = client.resync_requests;
        let d9 = Envelope::new(
            "d-9",
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(SessionDelta {
                session_id: sid.to_string(),
                seq: 9,
                coalesce_window_ms: 0,
                ops: vec![TranscriptDeltaOp::EntryAppend { entry: a4 }],
            })
            .unwrap(),
        );
        for f in bridge
            .translate_outbound(&engine, d9, "node-gap-a", t0 + Duration::from_millis(40))
            .await
            .delta_frames
        {
            client.apply_envelope(&f);
        }
        assert_eq!(client.resync_requests, resyncs_before_d9);
        assert_eq!(
            client.prose_by_id.get("a-4").map(String::as_str),
            Some("post-resync reply")
        );
    }

    #[tokio::test]
    async fn stale_snapshot_after_newer_delta_forces_resync_and_recovers_full_prose() {
        let engine = make_test_engine("node-gap-b").await;
        let sid = "sess-gap-b";
        let ts = now_rfc3339();

        let make_user = |id: &str, text: &str| TranscriptEntry::UserPrompt {
            id: id.to_string(),
            timestamp: ts.clone(),
            text: text.to_string(),
            attachments: Vec::new(),
            invoked_skill_label: None,
            compat_notice: None,
            sender_device_name: None,
            is_steered: false,
            source_session_id: None,
            source_session_title: None,
            delegation_depth: None,
            branch_id: None,
            detached: false,
            detached_at_epoch: None,
            turn_meta: None,
        };
        let make_asst = |id: &str, text: &str| TranscriptEntry::AssistantMessage {
            id: id.to_string(),
            timestamp: ts.clone(),
            text: text.to_string(),
            is_streaming: false,
            message_id: None,
            agent_id: Some("agy".to_string()),
            model_id: None,
            model_label: None,
            turn_usage: None,
            turn_duration_ms: None,
            branch_id: None,
            subagent_id: None,
            detached: false,
            detached_at_epoch: None,
            summary_of_branch_id: None,
            landed_by: None,
            merge_group_id: None,
            landed_trace: Vec::new(),
            turn_meta: None,
        };
        let hydrate = |entries: Vec<TranscriptEntry>, seq: u64| {
            Envelope::new(
                format!("hyd-b-{seq}"),
                "session.hydrate",
                now_rfc3339(),
                json!({
                    "sessionId": sid,
                    "agentId": "agy",
                    "workspacePath": "/tmp/synth-ws",
                    "title": "Stale Snapshot Session",
                    "initialSeq": seq,
                    "entries": entries,
                }),
            )
        };

        let u0 = make_user("u-0", "base prompt");
        let a6 = make_asst("a-6", "delta-6 reply");
        let a7 = make_asst("a-7", "delta-7 reply");
        let a8 = make_asst("a-8", "delta-8 reply");

        // Capture snapshot(N=5) from engine, then hold it back so delta(N+1=6) arrives first.
        engine.handle_envelope(hydrate(vec![u0.clone()], 5)).await;
        let mut rx = engine.subscribe_events();
        engine
            .handle_envelope(Envelope::new(
                "sub-stale-b",
                "session.subscribe",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let stale_snap5 = loop {
            let ev = rx.recv().await.expect("engine broadcast");
            if ev.message_type == "session.snapshot" {
                break ev;
            }
        };

        // Advance engine state to seq = 7 (containing a-6 and a-7).
        engine
            .handle_envelope(hydrate(vec![u0.clone(), a6.clone(), a7.clone()], 7))
            .await;

        let mut bridge = DaemonCatalogBridge::new();
        let mut client = StrictClientSyncReceiver::new();
        let t0 = Instant::now();

        // 1. delta(N+1 = 6) reaches bridge BEFORE snapshot(N = 5).
        let d6 = Envelope::new(
            "d-6",
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(SessionDelta {
                session_id: sid.to_string(),
                seq: 6,
                coalesce_window_ms: 0,
                ops: vec![TranscriptDeltaOp::EntryAppend { entry: a6.clone() }],
            })
            .unwrap(),
        );
        for f in bridge
            .translate_outbound(&engine, d6, "node-gap-b", t0)
            .await
            .delta_frames
        {
            client.apply_envelope(&f);
        }

        // 2. Stale snapshot(N = 5) reaches bridge AFTER delta(6) and resets client state.
        for f in bridge
            .translate_outbound(
                &engine,
                stale_snap5,
                "node-gap-b",
                t0 + Duration::from_millis(5),
            )
            .await
            .page_frames
        {
            client.apply_envelope(&f);
        }

        // 3. delta(N+2 = 7) reaches bridge; MUST NOT be numbered contiguously after stale snapshot(5).
        let d7 = Envelope::new(
            "d-7",
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(SessionDelta {
                session_id: sid.to_string(),
                seq: 7,
                coalesce_window_ms: 0,
                ops: vec![TranscriptDeltaOp::EntryAppend { entry: a7.clone() }],
            })
            .unwrap(),
        );
        for f in bridge
            .translate_outbound(&engine, d7, "node-gap-b", t0 + Duration::from_millis(10))
            .await
            .delta_frames
        {
            client.apply_envelope(&f);
        }

        assert!(
            client.resync_requests >= 1,
            "strict last+1 receiver MUST request resync when delta(N+1) preceded stale snapshot(N)"
        );

        // 4. Receiver resyncs and obtains fresh baseline matching engine state.
        let resync_sub = Envelope::new(
            "sub-resync-b",
            "session.subscribe",
            now_rfc3339(),
            json!({ "sessionId": sid, "fromSeq": client.last_seq }),
        );
        let forwarded = match bridge
            .handle_inbound(&engine, resync_sub, "node-gap-b")
            .await
        {
            InboundDisposition::ForwardToEngine(env) => env,
            other => panic!(
                "resync after stale snapshot must fall back to engine snapshot, got {other:?}"
            ),
        };
        let mut rx_resync = engine.subscribe_events();
        engine.handle_envelope(forwarded).await;
        let fresh_snap = loop {
            let ev = rx_resync.recv().await.expect("engine broadcast");
            if ev.message_type == "session.snapshot" {
                break ev;
            }
        };
        for f in bridge
            .translate_outbound(
                &engine,
                fresh_snap,
                "node-gap-b",
                t0 + Duration::from_millis(20),
            )
            .await
            .page_frames
        {
            client.apply_envelope(&f);
        }

        assert_eq!(
            client.prose_by_id.get("u-0").map(String::as_str),
            Some("base prompt")
        );
        assert_eq!(
            client.prose_by_id.get("a-6").map(String::as_str),
            Some("delta-6 reply")
        );
        assert_eq!(
            client.prose_by_id.get("a-7").map(String::as_str),
            Some("delta-7 reply")
        );

        // 5. Following contiguous delta(8) applies cleanly with zero further resyncs.
        let resyncs_before_d8 = client.resync_requests;
        let d8 = Envelope::new(
            "d-8",
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(SessionDelta {
                session_id: sid.to_string(),
                seq: 8,
                coalesce_window_ms: 0,
                ops: vec![TranscriptDeltaOp::EntryAppend { entry: a8 }],
            })
            .unwrap(),
        );
        for f in bridge
            .translate_outbound(&engine, d8, "node-gap-b", t0 + Duration::from_millis(30))
            .await
            .delta_frames
        {
            client.apply_envelope(&f);
        }
        assert_eq!(client.resync_requests, resyncs_before_d8);
        assert_eq!(
            client.prose_by_id.get("a-8").map(String::as_str),
            Some("delta-8 reply")
        );
    }

    #[tokio::test]
    async fn affinities_replace_and_throttled_deltas_produce_zero_spurious_gaps() {
        let engine = make_test_engine("node-no-gap-c").await;
        let sid = "sess-no-gap-c";
        let ts = now_rfc3339();

        let make_tool = |status: ToolCallStatus, out: &str| TranscriptEntry::ToolCall {
            id: "tc-c-1".to_string(),
            timestamp: ts.clone(),
            tool_call_id: "call-c-1".to_string(),
            title: "cargo test".to_string(),
            kind: Some("execute".to_string()),
            status,
            content: vec![ToolCallContent::Content {
                content: ContentBlock::Text {
                    text: out.to_string(),
                },
            }],
            locations: Vec::new(),
            raw_input: Some(json!({"cmd": "cargo test"})),
            raw_output: None,
            agent_id: Some("agy".to_string()),
            branch_id: None,
            subagent_id: None,
            detached: false,
            detached_at_epoch: None,
            turn_meta: None,
        };
        let hydrate = |entries: Vec<TranscriptEntry>, seq: u64| {
            Envelope::new(
                format!("hyd-c-{seq}"),
                "session.hydrate",
                now_rfc3339(),
                json!({
                    "sessionId": sid,
                    "agentId": "agy",
                    "workspacePath": "/tmp/synth-ws",
                    "title": "No Spurious Gap Session",
                    "initialSeq": seq,
                    "entries": entries,
                }),
            )
        };

        engine.handle_envelope(hydrate(Vec::new(), 10)).await;
        let mut rx = engine.subscribe_events();
        engine
            .handle_envelope(Envelope::new(
                "sub-c",
                "session.subscribe",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let snap10 = loop {
            let ev = rx.recv().await.expect("engine broadcast");
            if ev.message_type == "session.snapshot" {
                break ev;
            }
        };

        let mut bridge = DaemonCatalogBridge::with_throttle_window(Duration::from_millis(250));
        let mut client = StrictClientSyncReceiver::new();
        let t0 = Instant::now();

        for f in bridge
            .translate_outbound(&engine, snap10, "node-no-gap-c", t0)
            .await
            .page_frames
        {
            client.apply_envelope(&f);
        }

        // seq 11: AffinitiesReplace-only (emits 0 frames).
        let d11 = Envelope::new(
            "d-11",
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(SessionDelta {
                session_id: sid.to_string(),
                seq: 11,
                coalesce_window_ms: 0,
                ops: vec![TranscriptDeltaOp::AffinitiesReplace {
                    provider_affinities: Default::default(),
                    acp_session_id: None,
                }],
            })
            .unwrap(),
        );
        assert!(bridge
            .translate_outbound(&engine, d11, "node-no-gap-c", t0 + Duration::from_millis(5))
            .await
            .delta_frames
            .is_empty());

        // seq 12: EntryAppend starts running tool.
        let d12 = Envelope::new(
            "d-12",
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(SessionDelta {
                session_id: sid.to_string(),
                seq: 12,
                coalesce_window_ms: 50,
                ops: vec![TranscriptDeltaOp::EntryAppend {
                    entry: make_tool(ToolCallStatus::InProgress, "tick-0\n"),
                }],
            })
            .unwrap(),
        );
        for f in bridge
            .translate_outbound(
                &engine,
                d12,
                "node-no-gap-c",
                t0 + Duration::from_millis(10),
            )
            .await
            .delta_frames
        {
            client.apply_envelope(&f);
        }

        // seq 13..=15: 3 throttled ToolCallPatch chunks inside 250ms window (0 frames emitted).
        for (idx, seq) in (13..=15u64).enumerate() {
            let d = Envelope::new(
                format!("d-{seq}"),
                "session.delta",
                now_rfc3339(),
                serde_json::to_value(SessionDelta {
                    session_id: sid.to_string(),
                    seq,
                    coalesce_window_ms: 50,
                    ops: vec![TranscriptDeltaOp::ToolCallPatch {
                        entry_id: "tc-c-1".to_string(),
                        tool_call_id: "call-c-1".to_string(),
                        title: None,
                        kind: None,
                        status: Some(ToolCallStatus::InProgress),
                        content: Some(vec![ToolCallContent::Content {
                            content: ContentBlock::Text {
                                text: format!("tick-{}\n", idx + 1),
                            },
                        }]),
                        locations: None,
                        raw_input: None,
                        raw_output: None,
                        terminal_exit_code: None,
                        terminal_meta_id: None,
                        terminal_output_delta: None,
                    }],
                })
                .unwrap(),
            );
            assert!(bridge
                .translate_outbound(
                    &engine,
                    d,
                    "node-no-gap-c",
                    t0 + Duration::from_millis(20 + (idx as u64) * 20),
                )
                .await
                .delta_frames
                .is_empty());
        }

        // seq 16: Another AffinitiesReplace-only before timer flush.
        let d16 = Envelope::new(
            "d-16",
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(SessionDelta {
                session_id: sid.to_string(),
                seq: 16,
                coalesce_window_ms: 0,
                ops: vec![TranscriptDeltaOp::AffinitiesReplace {
                    provider_affinities: Default::default(),
                    acp_session_id: None,
                }],
            })
            .unwrap(),
        );
        assert!(bridge
            .translate_outbound(
                &engine,
                d16,
                "node-no-gap-c",
                t0 + Duration::from_millis(90)
            )
            .await
            .delta_frames
            .is_empty());

        // Timer flush emits coalesced patch with zero gap.
        engine
            .handle_envelope(hydrate(
                vec![make_tool(ToolCallStatus::InProgress, "tick-0\ntick-3\n")],
                16,
            ))
            .await;
        for f in bridge
            .flush_due_throttled(&engine, t0 + Duration::from_millis(265))
            .await
        {
            client.apply_envelope(&f);
        }

        // seq 17: Follow-up prose delta applies with zero spurious gap.
        let d17 = Envelope::new(
            "d-17",
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(SessionDelta {
                session_id: sid.to_string(),
                seq: 17,
                coalesce_window_ms: 0,
                ops: vec![TranscriptDeltaOp::EntryAppend {
                    entry: TranscriptEntry::AssistantMessage {
                        id: "a-17".to_string(),
                        timestamp: ts,
                        text: "all green".to_string(),
                        is_streaming: false,
                        message_id: None,
                        agent_id: Some("agy".to_string()),
                        model_id: None,
                        model_label: None,
                        turn_usage: None,
                        turn_duration_ms: None,
                        branch_id: None,
                        subagent_id: None,
                        detached: false,
                        detached_at_epoch: None,
                        summary_of_branch_id: None,
                        landed_by: None,
                        merge_group_id: None,
                        landed_trace: Vec::new(),
                        turn_meta: None,
                    },
                }],
            })
            .unwrap(),
        );
        for f in bridge
            .translate_outbound(
                &engine,
                d17,
                "node-no-gap-c",
                t0 + Duration::from_millis(280),
            )
            .await
            .delta_frames
        {
            client.apply_envelope(&f);
        }

        assert_eq!(client.resync_requests, 0);
        assert_eq!(client.duplicate_drops, 0);
        assert_eq!(
            client.prose_by_id.get("a-17").map(String::as_str),
            Some("all green")
        );
    }
}
