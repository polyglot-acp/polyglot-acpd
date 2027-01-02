//! Single-owner minimal Yingzao session engine bridging `v2.1` envelopes to a
//! supervised ACP child process.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use uuid::Uuid;
use yingzao_envelope::{
    Envelope, EnvelopeHeader, EnvelopeKind, HookKind, TerminalStatus, DEFAULT_MAX_FRAME_BYTES,
};

use crate::acp_peer::{AcpEvent, AcpPeer, RequestResponder};
use crate::process::SupervisedChild;

/// Bounded per-process idempotency window (hot-process retry guard).
const IDEMPOTENCY_WINDOW_CAP: usize = 256;

/// Bounded unacknowledged fact ring cap; ACKs free early, cap prevents unbounded RAM.
const UNACKED_RING_CAP: usize = 256;

/// Bounded durable-fact send queue; if host stdout stalls past capacity, dropped
/// fact sequences are tracked and surfaced via an explicit `gap` envelope.
const FACT_QUEUE_CAP: usize = 256;

/// Bounded live-delta send queue; if host stdout lags, oldest `evt.live` drops
/// first so reading the ACP child stdout is NEVER backpressured.
const LIVE_QUEUE_CAP: usize = 64;

/// Maximum UTF-8 bytes per `text.final` fact body (half of the 1 MiB unified
/// frame cap) so huge replies never violate frame limits or break `seq`.
const MAX_TEXT_FACT_BODY_BYTES: usize = DEFAULT_MAX_FRAME_BYTES / 2;

#[derive(Debug, Deserialize)]
struct SessionOpenPayload {
    command: String,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    resume_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PromptSendPayload {
    text: String,
}

struct PendingHook {
    exec_id: String,
    turn_id: String,
    hook_kind: HookKind,
    responder: RequestResponder,
}

struct ActiveTurn {
    turn_id: String,
    exec_id: String,
    req_id: String,
    accumulated_text: String,
    live_no: u64,
    cancelled: bool,
}

struct SessionRuntime {
    session_id: String,
    provider_session_id: String,
    child: SupervisedChild,
    peer: AcpPeer,
    active_turn: Option<ActiveTurn>,
    pending_hooks: HashMap<String, PendingHook>,
    unacked_facts: VecDeque<u64>,
    pending_gap: Option<(u64, u64)>,
}

struct PromptFinished {
    session_id: String,
    exec_id: String,
    result: Result<Value, String>,
}

/// Outbound frame wrapper separating bounded durable facts from droppable live deltas.
pub struct OutboundSender {
    fact_tx: mpsc::Sender<Envelope>,
    live_tx: mpsc::Sender<Envelope>,
}

impl OutboundSender {
    pub fn new(fact_tx: mpsc::Sender<Envelope>, live_tx: mpsc::Sender<Envelope>) -> Self {
        Self { fact_tx, live_tx }
    }

    pub fn try_send_fact(&self, env: Envelope) -> bool {
        self.fact_tx.try_send(env).is_ok()
    }

    /// Non-blocking live send: drops on full queue so child stdout never stalls.
    pub fn try_send_live(&self, env: Envelope) {
        let _ = self.live_tx.try_send(env);
    }
}

pub fn create_outbound_channels() -> (
    OutboundSender,
    mpsc::Receiver<Envelope>,
    mpsc::Receiver<Envelope>,
) {
    let (fact_tx, fact_rx) = mpsc::channel(FACT_QUEUE_CAP);
    let (live_tx, live_rx) = mpsc::channel(LIVE_QUEUE_CAP);
    (OutboundSender::new(fact_tx, live_tx), fact_rx, live_rx)
}

pub struct Engine {
    boot_epoch: u64,
    outbound: OutboundSender,
    session: Option<SessionRuntime>,
    session_next_seq: HashMap<String, u64>,
    acp_events: Option<mpsc::Receiver<AcpEvent>>,
    prompt_done_tx: mpsc::UnboundedSender<PromptFinished>,
    prompt_done_rx: mpsc::UnboundedReceiver<PromptFinished>,
    seen_req_ids: HashSet<String>,
    seen_req_order: VecDeque<String>,
}

impl Engine {
    pub fn new(boot_epoch: u64, outbound: OutboundSender) -> Self {
        let (prompt_done_tx, prompt_done_rx) = mpsc::unbounded_channel();
        Self {
            boot_epoch,
            outbound,
            session: None,
            session_next_seq: HashMap::new(),
            acp_events: None,
            prompt_done_tx,
            prompt_done_rx,
            seen_req_ids: HashSet::new(),
            seen_req_order: VecDeque::new(),
        }
    }

    pub async fn run(mut self, mut inbound_rx: mpsc::Receiver<Envelope>) {
        loop {
            tokio::select! {
                maybe_env = inbound_rx.recv() => {
                    match maybe_env {
                        Some(env) => self.handle_inbound(env).await,
                        None => break, // stdin EOF -> tear down child trees and exit cleanly.
                    }
                }
                Some(done) = self.prompt_done_rx.recv() => {
                    self.handle_prompt_finished(done);
                }
                maybe_acp = recv_optional(&mut self.acp_events) => {
                    match maybe_acp {
                        Some(AcpEvent::Notification { method, params }) => {
                            self.handle_acp_notification(&method, params);
                        }
                        Some(AcpEvent::IncomingRequest { method, params, responder }) => {
                            self.handle_acp_request(&method, params, responder).await;
                        }
                        Some(AcpEvent::Closed) => {
                            self.handle_acp_closed();
                            self.acp_events = None;
                        }
                        None => {}
                    }
                }
            }
        }

        if let Some(mut sess) = self.session.take() {
            sess.pending_hooks.clear();
            sess.child.kill_tree().await;
        }
    }

    async fn handle_inbound(&mut self, env: Envelope) {
        match env.header.kind {
            EnvelopeKind::EngineAck => {
                if env.header.boot_epoch == Some(self.boot_epoch) {
                    if let (Some(ack_seq), Some(sess)) = (env.header.ack_seq, self.session.as_mut())
                    {
                        if sess.session_id == env.header.session_id {
                            while sess
                                .unacked_facts
                                .front()
                                .is_some_and(|&seq| seq <= ack_seq)
                            {
                                sess.unacked_facts.pop_front();
                            }
                        }
                    }
                }
            }
            EnvelopeKind::Cmd => {
                let Some(req_id) = env.header.req_id.clone() else {
                    return;
                };
                if !self.record_req_id(&req_id) {
                    return; // Hot-process duplicate retry guard.
                }
                match env.header.event_type.as_deref() {
                    Some("session.open") => self.handle_session_open(env).await,
                    Some("prompt.send") => self.handle_prompt_send(env).await,
                    Some("hook.resolve") => self.handle_hook_resolve(env).await,
                    Some("turn.cancel") => self.handle_turn_cancel(env).await,
                    _ => {}
                }
            }
            _ => {}
        }
    }

    async fn handle_session_open(&mut self, env: Envelope) {
        let session_id = env.header.session_id.clone();
        let req_id = env.header.req_id.clone();
        let cfg = match serde_json::from_slice::<SessionOpenPayload>(&env.body) {
            Ok(c) => c,
            Err(e) => {
                self.emit_open_failed(&session_id, req_id, format!("invalid session.open body: {e}"));
                return;
            }
        };

        if let Some(mut prev) = self.session.take() {
            prev.pending_hooks.clear();
            prev.child.kill_tree().await;
        }

        let cwd_path = cfg.cwd.as_deref().map(PathBuf::from);
        let (mut child, stdin, stdout) =
            match SupervisedChild::spawn(&cfg.command, &cfg.args, cwd_path.as_deref()) {
                Ok(v) => v,
                Err(err) => {
                    self.emit_open_failed(&session_id, req_id, err);
                    return;
                }
            };
        let child_pid = child.pid();

        let (peer, rx) = AcpPeer::spawn(stdout, stdin);

        // ACP initialize handshake.
        if let Err(err) = peer
            .call(
                "initialize",
                json!({
                    "protocolVersion": 1,
                    "clientCapabilities": {},
                    "clientInfo": { "name": "polyglot-yingzao", "version": "0.1.0" },
                }),
            )
            .await
        {
            child.kill_tree().await;
            self.emit_open_failed(&session_id, req_id, format!("initialize failed: {err}"));
            return;
        }

        // Open or resume ACP session.
        let cwd_str = cfg.cwd.unwrap_or_else(|| ".".to_string());
        let provider_session_id = if let Some(resume_id) = cfg.resume_id.filter(|s| !s.is_empty()) {
            match peer
                .call(
                    "session/load",
                    json!({ "sessionId": resume_id, "cwd": cwd_str, "mcpServers": [] }),
                )
                .await
            {
                Ok(res) => res
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
                    .unwrap_or(resume_id),
                Err(err) => {
                    child.kill_tree().await;
                    self.emit_open_failed(
                        &session_id,
                        req_id,
                        format!("session/load failed (missing material, turn not started): {err}"),
                    );
                    return;
                }
            }
        } else {
            match peer
                .call("session/new", json!({ "cwd": cwd_str, "mcpServers": [] }))
                .await
            {
                Ok(res) => match res.get("sessionId").and_then(Value::as_str) {
                    Some(id) if !id.is_empty() => id.to_string(),
                    _ => {
                        child.kill_tree().await;
                        self.emit_open_failed(
                            &session_id,
                            req_id,
                            "session/new returned empty sessionId".to_string(),
                        );
                        return;
                    }
                },
                Err(err) => {
                    child.kill_tree().await;
                    self.emit_open_failed(&session_id, req_id, format!("session/new failed: {err}"));
                    return;
                }
            }
        };

        let mut sess = SessionRuntime {
            session_id: session_id.clone(),
            provider_session_id: provider_session_id.clone(),
            child,
            peer,
            active_turn: None,
            pending_hooks: HashMap::new(),
            unacked_facts: VecDeque::new(),
            pending_gap: None,
        };

        // Emit resume.updated with raw UTF-8 provider session ID bytes (zero base64).
        let resume_hdr =
            EnvelopeHeader::new(EnvelopeKind::ResumeUpdated, sess.session_id.clone(), now_ms());
        emit_fact(
            &self.outbound,
            self.boot_epoch,
            &mut self.session_next_seq,
            &mut sess,
            resume_hdr,
            provider_session_id.into_bytes(),
        );

        // Emit session.ready fact (carries childPid for observability / zero-orphan audit).
        let mut ready_hdr =
            EnvelopeHeader::new(EnvelopeKind::EvtFact, sess.session_id.clone(), now_ms());
        ready_hdr.event_type = Some("session.ready".to_string());
        ready_hdr.req_id = req_id;
        let ready_body = json!({
            "providerSessionId": sess.provider_session_id,
            "childPid": child_pid,
        })
        .to_string()
        .into_bytes();
        emit_fact(
            &self.outbound,
            self.boot_epoch,
            &mut self.session_next_seq,
            &mut sess,
            ready_hdr,
            ready_body,
        );

        self.session = Some(sess);
        self.acp_events = Some(rx);
    }

    fn emit_open_failed(&mut self, session_id: &str, req_id: Option<String>, error: String) {
        let entry = self
            .session_next_seq
            .entry(session_id.to_string())
            .or_insert(1);
        let seq = *entry;
        *entry += 1;
        let mut hdr = EnvelopeHeader::new(EnvelopeKind::EvtFact, session_id.to_string(), now_ms());
        hdr.event_type = Some("session.open_failed".to_string());
        hdr.req_id = req_id;
        hdr.boot_epoch = Some(self.boot_epoch);
        hdr.seq = Some(seq);
        let body = json!({ "error": error }).to_string().into_bytes();
        let _ = self.outbound.try_send_fact(Envelope::new(hdr, body));
    }

    async fn handle_prompt_send(&mut self, env: Envelope) {
        let Some(sess) = self.session.as_mut() else {
            return;
        };
        if sess.session_id != env.header.session_id || sess.active_turn.is_some() {
            return;
        }
        let text = match serde_json::from_slice::<PromptSendPayload>(&env.body) {
            Ok(p) => p.text,
            Err(_) => match String::from_utf8(env.body) {
                Ok(s) => s,
                Err(_) => return,
            },
        };

        let turn_id = Uuid::new_v4().to_string();
        let exec_id = Uuid::new_v4().to_string();
        let req_id = env.header.req_id.unwrap_or_default();

        let mut start_hdr =
            EnvelopeHeader::new(EnvelopeKind::TurnStarted, sess.session_id.clone(), now_ms());
        start_hdr.turn_id = Some(turn_id.clone());
        start_hdr.exec_id = Some(exec_id.clone());
        start_hdr.req_id = if req_id.is_empty() {
            None
        } else {
            Some(req_id.clone())
        };
        emit_fact(
            &self.outbound,
            self.boot_epoch,
            &mut self.session_next_seq,
            sess,
            start_hdr,
            Vec::new(),
        );

        sess.active_turn = Some(ActiveTurn {
            turn_id,
            exec_id: exec_id.clone(),
            req_id,
            accumulated_text: String::new(),
            live_no: 0,
            cancelled: false,
        });

        let peer = sess.peer.clone();
        let session_id = sess.session_id.clone();
        let provider_sid = sess.provider_session_id.clone();
        let done_tx = self.prompt_done_tx.clone();

        tokio::spawn(async move {
            let result = peer
                .call(
                    "session/prompt",
                    json!({
                        "sessionId": provider_sid,
                        "prompt": [{ "type": "text", "text": text }],
                    }),
                )
                .await;
            let _ = done_tx.send(PromptFinished {
                session_id,
                exec_id,
                result,
            });
        });
    }

    async fn handle_hook_resolve(&mut self, env: Envelope) {
        let Some(sess) = self.session.as_mut() else {
            return;
        };
        if sess.session_id != env.header.session_id {
            return;
        }
        let Some(hook_id) = env.header.hook_id.clone() else {
            return;
        };
        let Some(hook) = sess.pending_hooks.get(&hook_id) else {
            return;
        };
        if env.header.exec_id.as_deref() != Some(hook.exec_id.as_str())
            || env.header.hook_kind != Some(hook.hook_kind)
        {
            return;
        }
        // Only resolve hooks belonging to the currently active execution.
        if sess
            .active_turn
            .as_ref()
            .map_or(true, |t| t.exec_id != hook.exec_id)
        {
            return;
        }
        let Some(hook) = sess.pending_hooks.remove(&hook_id) else {
            return;
        };

        let response_val: Value = serde_json::from_slice(&env.body)
            .unwrap_or_else(|_| json!({ "outcome": { "outcome": "cancelled" } }));
        let _ = hook.responder.reply_result(response_val).await;

        let mut closed_hdr =
            EnvelopeHeader::new(EnvelopeKind::HookClosed, sess.session_id.clone(), now_ms());
        closed_hdr.turn_id = Some(hook.turn_id);
        closed_hdr.exec_id = Some(hook.exec_id);
        closed_hdr.hook_id = Some(hook_id);
        closed_hdr.hook_kind = Some(hook.hook_kind);
        emit_fact(
            &self.outbound,
            self.boot_epoch,
            &mut self.session_next_seq,
            sess,
            closed_hdr,
            Vec::new(),
        );
    }

    async fn handle_turn_cancel(&mut self, env: Envelope) {
        let Some(sess) = self.session.as_mut() else {
            return;
        };
        if sess.session_id != env.header.session_id {
            return;
        }
        if let Some(turn) = sess.active_turn.as_mut() {
            turn.cancelled = true;
        }
        // Drop any open pending hooks so child unblocks without emitting late hook.closed.
        sess.pending_hooks.clear();
        let _ = sess
            .peer
            .notify("session/cancel", json!({ "sessionId": sess.provider_session_id }))
            .await;
    }

    fn handle_acp_notification(&mut self, method: &str, params: Option<Value>) {
        if method != "session/update" {
            return;
        }
        let Some(sess) = self.session.as_mut() else {
            return;
        };
        let Some(turn) = sess.active_turn.as_mut() else {
            return;
        };
        let Some(update) = params.as_ref().and_then(|p| p.get("update")) else {
            return;
        };
        let kind = update
            .get("sessionUpdate")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if kind != "agent_message_chunk" {
            return;
        }
        let Some(text) = update
            .get("content")
            .and_then(|c| c.get("text"))
            .and_then(Value::as_str)
        else {
            return;
        };
        if text.is_empty() {
            return;
        }

        turn.accumulated_text.push_str(text);
        turn.live_no += 1;

        let anchor_seq = self
            .session_next_seq
            .get(&sess.session_id)
            .copied()
            .unwrap_or(1)
            .saturating_sub(1)
            .max(1);
        let mut live_hdr =
            EnvelopeHeader::new(EnvelopeKind::EvtLive, sess.session_id.clone(), now_ms());
        live_hdr.event_type = Some("text.delta".to_string());
        live_hdr.turn_id = Some(turn.turn_id.clone());
        live_hdr.exec_id = Some(turn.exec_id.clone());
        live_hdr.boot_epoch = Some(self.boot_epoch);
        live_hdr.seq = Some(anchor_seq);
        live_hdr.live_no = Some(turn.live_no);
        self.outbound
            .try_send_live(Envelope::new(live_hdr, text.as_bytes().to_vec()));
    }

    async fn handle_acp_request(
        &mut self,
        method: &str,
        params: Option<Value>,
        responder: RequestResponder,
    ) {
        if method != "session/request_permission" {
            let _ = responder
                .reply_error(-32601, &format!("unsupported client method: {method}"))
                .await;
            return;
        }
        let Some(sess) = self.session.as_mut() else {
            let _ = responder.reply_error(-32000, "no active session").await;
            return;
        };
        let Some(turn) = sess.active_turn.as_ref() else {
            let _ = responder.reply_error(-32000, "no active turn").await;
            return;
        };
        let turn_id = turn.turn_id.clone();
        let exec_id = turn.exec_id.clone();

        // Globally unique UUIDv4 hook_id (never reuse CLI's local JSON-RPC id).
        let hook_id = Uuid::new_v4().to_string();
        let mut open_hdr =
            EnvelopeHeader::new(EnvelopeKind::HookOpened, sess.session_id.clone(), now_ms());
        open_hdr.turn_id = Some(turn_id.clone());
        open_hdr.exec_id = Some(exec_id.clone());
        open_hdr.hook_id = Some(hook_id.clone());
        open_hdr.hook_kind = Some(HookKind::Approval);

        let body = serde_json::to_vec(&params.unwrap_or(Value::Null)).unwrap_or_default();
        sess.pending_hooks.insert(
            hook_id,
            PendingHook {
                exec_id,
                turn_id,
                hook_kind: HookKind::Approval,
                responder,
            },
        );
        emit_fact(
            &self.outbound,
            self.boot_epoch,
            &mut self.session_next_seq,
            sess,
            open_hdr,
            body,
        );
    }

    fn handle_prompt_finished(&mut self, done: PromptFinished) {
        let Some(sess) = self.session.as_mut() else {
            return;
        };
        if sess.session_id != done.session_id {
            return;
        }
        if sess
            .active_turn
            .as_ref()
            .map_or(true, |t| t.exec_id != done.exec_id)
        {
            return;
        }
        let Some(turn) = sess.active_turn.take() else {
            return;
        };
        sess.pending_hooks.clear();

        if !turn.accumulated_text.is_empty() {
            for chunk in split_utf8_chunks(&turn.accumulated_text, MAX_TEXT_FACT_BODY_BYTES) {
                let mut fact_hdr =
                    EnvelopeHeader::new(EnvelopeKind::EvtFact, sess.session_id.clone(), now_ms());
                fact_hdr.event_type = Some("text.final".to_string());
                fact_hdr.turn_id = Some(turn.turn_id.clone());
                fact_hdr.exec_id = Some(turn.exec_id.clone());
                emit_fact(
                    &self.outbound,
                    self.boot_epoch,
                    &mut self.session_next_seq,
                    sess,
                    fact_hdr,
                    chunk.as_bytes().to_vec(),
                );
            }
        }

        let terminal = match (&done.result, turn.cancelled) {
            (_, true) => TerminalStatus::Cancelled,
            (Ok(val), false) => match val.get("stopReason").and_then(Value::as_str) {
                Some("cancelled") => TerminalStatus::Cancelled,
                _ => TerminalStatus::Completed,
            },
            (Err(_), false) => TerminalStatus::Failed,
        };

        let mut end_hdr =
            EnvelopeHeader::new(EnvelopeKind::TurnEnded, sess.session_id.clone(), now_ms());
        end_hdr.turn_id = Some(turn.turn_id);
        end_hdr.exec_id = Some(turn.exec_id);
        end_hdr.req_id = if turn.req_id.is_empty() {
            None
        } else {
            Some(turn.req_id)
        };
        end_hdr.terminal = Some(terminal);
        end_hdr.bg_open = Some(false);
        emit_fact(
            &self.outbound,
            self.boot_epoch,
            &mut self.session_next_seq,
            sess,
            end_hdr,
            Vec::new(),
        );
    }

    fn handle_acp_closed(&mut self) {
        let Some(sess) = self.session.as_mut() else {
            return;
        };
        sess.pending_hooks.clear();
        if let Some(turn) = sess.active_turn.take() {
            let mut end_hdr =
                EnvelopeHeader::new(EnvelopeKind::TurnEnded, sess.session_id.clone(), now_ms());
            end_hdr.turn_id = Some(turn.turn_id);
            end_hdr.exec_id = Some(turn.exec_id);
            end_hdr.req_id = if turn.req_id.is_empty() {
                None
            } else {
                Some(turn.req_id)
            };
            end_hdr.terminal = Some(TerminalStatus::Unknown);
            end_hdr.bg_open = Some(false);
            emit_fact(
            &self.outbound,
            self.boot_epoch,
            &mut self.session_next_seq,
            sess,
            end_hdr,
            Vec::new(),
        );
        }
    }

    fn record_req_id(&mut self, req_id: &str) -> bool {
        if self.seen_req_ids.contains(req_id) {
            return false;
        }
        if self.seen_req_order.len() >= IDEMPOTENCY_WINDOW_CAP {
            if let Some(old) = self.seen_req_order.pop_front() {
                self.seen_req_ids.remove(&old);
            }
        }
        self.seen_req_ids.insert(req_id.to_string());
        self.seen_req_order.push_back(req_id.to_string());
        true
    }
}

/// Allocates the next `seq`, flushes any pending `gap` envelope first, and
/// enqueues the fact non-blockingly (recording a gap if the bounded fact queue
/// is saturated so host stdout stalls never deadlock child stdout reads).
fn emit_fact(
    outbound: &OutboundSender,
    boot_epoch: u64,
    session_next_seq: &mut HashMap<String, u64>,
    sess: &mut SessionRuntime,
    mut header: EnvelopeHeader,
    body: Vec<u8>,
) {
    let next_counter = session_next_seq
        .entry(sess.session_id.clone())
        .or_insert(1);

    if let Some((gap_from, gap_to)) = sess.pending_gap {
        let gap_seq = gap_to + 1;
        let mut gap_hdr =
            EnvelopeHeader::new(EnvelopeKind::Gap, sess.session_id.clone(), now_ms());
        gap_hdr.boot_epoch = Some(boot_epoch);
        gap_hdr.seq = Some(gap_seq);
        gap_hdr.gap_from = Some(gap_from);
        gap_hdr.gap_to = Some(gap_to);
        if outbound.try_send_fact(Envelope::new(gap_hdr, Vec::new())) {
            sess.pending_gap = None;
            *next_counter = gap_seq + 1;
        } else {
            let dropped_seq = *next_counter;
            *next_counter += 1;
            sess.pending_gap = Some((gap_from, dropped_seq));
            return;
        }
    }

    let seq = alloc_seq(next_counter, sess);
    header.boot_epoch = Some(boot_epoch);
    header.seq = Some(seq);
    if !outbound.try_send_fact(Envelope::new(header, body)) {
        sess.pending_gap = Some(match sess.pending_gap {
            Some((from, _)) => (from, seq),
            None => (seq, seq),
        });
    }
}

fn alloc_seq(next_counter: &mut u64, sess: &mut SessionRuntime) -> u64 {
    let seq = *next_counter;
    *next_counter += 1;
    if sess.unacked_facts.len() >= UNACKED_RING_CAP {
        sess.unacked_facts.pop_front();
    }
    sess.unacked_facts.push_back(seq);
    seq
}

fn split_utf8_chunks(s: &str, max_bytes: usize) -> Vec<&str> {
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

async fn recv_optional(rx: &mut Option<mpsc::Receiver<AcpEvent>>) -> Option<AcpEvent> {
    match rx {
        Some(channel) => channel.recv().await,
        None => std::future::pending().await,
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
