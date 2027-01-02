//! Outbound `v2.1` envelope framing, per-session sequence allocation, bounded
//! queues, droppable live deltas, and proactive explicit `gap` flushing.

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::json;
use tokio::sync::mpsc;
use yingzao_envelope::{
    Envelope, EnvelopeCodec, EnvelopeHeader, EnvelopeKind, DEFAULT_MAX_FRAME_BYTES,
};

/// Bounded durable-fact wire queue; non-lifecycle facts shed into an explicit
/// `gap` on saturation, while critical lifecycle facts wait up to
/// [`LIFECYCLE_SEND_TIMEOUT`] before tearing down to avoid silent deadlock.
const FACT_QUEUE_CAP: usize = 256;

/// Bounded live-delta queue; drops immediately when full so child stdout never stalls.
const LIVE_QUEUE_CAP: usize = 64;

/// Maximum UTF-8 bytes per `text.final` fact body (half of the 1 MiB unified
/// frame cap) so huge replies never violate frame limits or break `seq`.
pub const MAX_TEXT_FACT_BODY_BYTES: usize = DEFAULT_MAX_FRAME_BYTES / 2;

/// Bounded wait before aborting when host stdout is completely stalled on a
/// critical lifecycle fact (`turn.started`, `hook.opened`, `hook.closed`,
/// `turn.ended`, `resume.updated`, `session.ready`).
const LIFECYCLE_SEND_TIMEOUT: Duration = Duration::from_secs(2);

/// Pre-encoded binary wire frames separated into durable facts and droppable live deltas.
pub struct OutboundSender {
    codec: EnvelopeCodec,
    fact_tx: mpsc::Sender<Vec<u8>>,
    live_tx: mpsc::Sender<Vec<u8>>,
}

impl OutboundSender {
    pub fn new(fact_tx: mpsc::Sender<Vec<u8>>, live_tx: mpsc::Sender<Vec<u8>>) -> Self {
        Self {
            codec: EnvelopeCodec::default(),
            fact_tx,
            live_tx,
        }
    }

    pub fn encode(&self, env: &Envelope) -> Result<Vec<u8>, String> {
        self.codec.encode(env).map_err(|e| e.to_string())
    }

    pub fn try_send_live(&self, env: &Envelope) {
        if let Ok(bytes) = self.codec.encode(env) {
            let _ = self.live_tx.try_send(bytes);
        }
    }
}

pub fn create_outbound_channels() -> (
    OutboundSender,
    mpsc::Receiver<Vec<u8>>,
    mpsc::Receiver<Vec<u8>>,
) {
    let (fact_tx, fact_rx) = mpsc::channel(FACT_QUEUE_CAP);
    let (live_tx, live_rx) = mpsc::channel(LIVE_QUEUE_CAP);
    (OutboundSender::new(fact_tx, live_tx), fact_rx, live_rx)
}

/// Owns per-session engine `seq` counters, pending `gap` ranges, and bounded
/// outbound delivery without holding any reference to `Engine` or child I/O.
pub struct DeliveryState {
    boot_epoch: u64,
    outbound: OutboundSender,
    session_next_seq: HashMap<String, u64>,
    pending_gaps: HashMap<String, (u64, u64)>,
}

impl DeliveryState {
    pub fn new(boot_epoch: u64, outbound: OutboundSender) -> Self {
        Self {
            boot_epoch,
            outbound,
            session_next_seq: HashMap::new(),
            pending_gaps: HashMap::new(),
        }
    }

    pub fn boot_epoch(&self) -> u64 {
        self.boot_epoch
    }

    pub fn has_pending_gap(&self, session_id: &str) -> bool {
        self.pending_gaps.contains_key(session_id)
    }

    pub fn clear_pending_gap(&mut self, session_id: &str) {
        self.pending_gaps.remove(session_id);
    }

    pub fn prevalidate_frame(&self, env: &Envelope) -> Result<(), String> {
        self.outbound.encode(env).map(|_| ())
    }

    pub async fn reserve_if_pending_gap(
        &self,
        has_pending_gap: bool,
    ) -> Result<mpsc::OwnedPermit<Vec<u8>>, mpsc::error::SendError<()>> {
        if !has_pending_gap {
            return std::future::pending().await;
        }
        self.outbound.fact_tx.clone().reserve_owned().await
    }

    pub fn flush_pending_gap_with_permit(
        &mut self,
        session_id: &str,
        permit: mpsc::OwnedPermit<Vec<u8>>,
    ) {
        let Some((gap_from, gap_to)) = self.pending_gaps.get(session_id).copied() else {
            return;
        };
        let gap_seq = gap_to + 1;
        let gap_env = build_gap_envelope(self.boot_epoch, session_id, gap_from, gap_to);
        if let Ok(bytes) = self.outbound.encode(&gap_env) {
            permit.send(bytes);
            self.pending_gaps.remove(session_id);
            *self
                .session_next_seq
                .entry(session_id.to_string())
                .or_insert(1) = gap_seq + 1;
        }
    }

    pub fn emit_live_text_delta(
        &self,
        session_id: &str,
        turn_id: &str,
        exec_id: &str,
        live_no: u64,
        text: &str,
    ) {
        let anchor_seq = self
            .session_next_seq
            .get(session_id)
            .copied()
            .unwrap_or(1)
            .saturating_sub(1)
            .max(1);
        let mut live_hdr =
            EnvelopeHeader::new(EnvelopeKind::EvtLive, session_id.to_string(), now_ms());
        live_hdr.event_type = Some("text.delta".to_string());
        live_hdr.turn_id = Some(turn_id.to_string());
        live_hdr.exec_id = Some(exec_id.to_string());
        live_hdr.boot_epoch = Some(self.boot_epoch);
        live_hdr.seq = Some(anchor_seq);
        live_hdr.live_no = Some(live_no);
        self.outbound
            .try_send_live(&Envelope::new(live_hdr, text.as_bytes().to_vec()));
    }

    pub async fn emit_open_failed(
        &mut self,
        session_id: &str,
        req_id: Option<String>,
        error: String,
    ) -> bool {
        let mut hdr = EnvelopeHeader::new(EnvelopeKind::EvtFact, session_id.to_string(), now_ms());
        hdr.event_type = Some("session.open_failed".to_string());
        hdr.req_id = req_id;
        let body = json!({ "error": error }).to_string().into_bytes();
        self.emit_lifecycle_fact(hdr, body).await
    }

    pub async fn emit_cmd_rejected(
        &mut self,
        session_id: &str,
        req_id: Option<String>,
        reason: String,
    ) -> bool {
        let mut hdr = EnvelopeHeader::new(EnvelopeKind::EvtFact, session_id.to_string(), now_ms());
        hdr.event_type = Some("cmd.rejected".to_string());
        hdr.req_id = req_id;
        let body = json!({ "reason": reason }).to_string().into_bytes();
        self.emit_lifecycle_fact(hdr, body).await
    }

    /// Emits a non-lifecycle fact non-blockingly; on queue saturation, tracks
    /// an explicit `gap` range that is proactively drained as soon as capacity
    /// returns.
    pub fn emit_best_effort_fact(&mut self, mut header: EnvelopeHeader, body: Vec<u8>) {
        let sid = header.session_id.clone();
        if let Some((gap_from, gap_to)) = self.pending_gaps.get(&sid).copied() {
            let gap_seq = gap_to + 1;
            let gap_env = build_gap_envelope(self.boot_epoch, &sid, gap_from, gap_to);
            if let Ok(bytes) = self.outbound.encode(&gap_env) {
                if self.outbound.fact_tx.try_send(bytes).is_ok() {
                    self.pending_gaps.remove(&sid);
                    *self.session_next_seq.entry(sid.clone()).or_insert(1) = gap_seq + 1;
                } else {
                    let next_counter = self.session_next_seq.entry(sid.clone()).or_insert(1);
                    let dropped = *next_counter;
                    *next_counter += 1;
                    self.pending_gaps.insert(sid, (gap_from, dropped));
                    return;
                }
            }
        }

        let seq = self.allocate_seq(&sid);
        header.boot_epoch = Some(self.boot_epoch);
        header.seq = Some(seq);
        let Ok(bytes) = self.outbound.encode(&Envelope::new(header, body)) else {
            self.record_gap(&sid, seq);
            return;
        };
        if self.outbound.fact_tx.try_send(bytes).is_err() {
            self.record_gap(&sid, seq);
        }
    }

    /// Emits a critical lifecycle fact (flushing any pending `gap` first) with a
    /// bounded send timeout. Returns `false` if host stdout is permanently wedged
    /// or encoding fails so the caller triggers `fatal_abort`.
    pub async fn emit_lifecycle_fact(&mut self, mut header: EnvelopeHeader, body: Vec<u8>) -> bool {
        let sid = header.session_id.clone();

        if let Some((gap_from, gap_to)) = self.pending_gaps.get(&sid).copied() {
            let gap_seq = gap_to + 1;
            let gap_env = build_gap_envelope(self.boot_epoch, &sid, gap_from, gap_to);
            let Ok(gap_bytes) = self.outbound.encode(&gap_env) else {
                return false;
            };
            if tokio::time::timeout(
                LIFECYCLE_SEND_TIMEOUT,
                self.outbound.fact_tx.send(gap_bytes),
            )
            .await
            .map_or(true, |r| r.is_err())
            {
                return false;
            }
            self.pending_gaps.remove(&sid);
            *self.session_next_seq.entry(sid.clone()).or_insert(1) = gap_seq + 1;
        }

        let seq = self.allocate_seq(&sid);
        header.boot_epoch = Some(self.boot_epoch);
        header.seq = Some(seq);
        let Ok(bytes) = self.outbound.encode(&Envelope::new(header, body)) else {
            return false;
        };
        !tokio::time::timeout(LIFECYCLE_SEND_TIMEOUT, self.outbound.fact_tx.send(bytes))
            .await
            .map_or(true, |r| r.is_err())
    }

    fn allocate_seq(&mut self, session_id: &str) -> u64 {
        let entry = self
            .session_next_seq
            .entry(session_id.to_string())
            .or_insert(1);
        let seq = *entry;
        *entry += 1;
        seq
    }

    fn record_gap(&mut self, session_id: &str, seq: u64) {
        let range = match self.pending_gaps.get(session_id).copied() {
            Some((from, _)) => (from, seq),
            None => (seq, seq),
        };
        self.pending_gaps.insert(session_id.to_string(), range);
    }
}

pub fn split_utf8_chunks(s: &str, max_bytes: usize) -> Vec<&str> {
    let mut out = Vec::new();
    let mut start = 0;
    while start < s.len() {
        let mut end = (start + max_bytes).min(s.len());
        while end > start && !s.is_char_boundary(end) {
            end -= 1;
        }
        out.push(&s[start..end]);
        start = end;
    }
    out
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn build_gap_envelope(boot_epoch: u64, session_id: &str, gap_from: u64, gap_to: u64) -> Envelope {
    let mut hdr = EnvelopeHeader::new(EnvelopeKind::Gap, session_id.to_string(), now_ms());
    hdr.boot_epoch = Some(boot_epoch);
    hdr.seq = Some(gap_to + 1);
    hdr.gap_from = Some(gap_from);
    hdr.gap_to = Some(gap_to);
    Envelope::new(hdr, Vec::new())
}
