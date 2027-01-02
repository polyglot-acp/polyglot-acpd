//! Single-owner minimal Yingzao session engine bridging `v2.1` envelopes to a
//! supervised ACP child process over ONE strictly-ordered ACP event channel.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use uuid::Uuid;
use yingzao_envelope::{
    Envelope, EnvelopeCodec, EnvelopeHeader, EnvelopeKind, HookKind, TerminalStatus,
    DEFAULT_MAX_FRAME_BYTES,
};

use crate::acp_peer::{AcpEvent, AcpPeer, RequestResponder};
use crate::process::SupervisedChild;

/// Bounded per-process idempotency window (hot-process retry guard).
const IDEMPOTENCY_WINDOW_CAP: usize = 256;

/// Bounded durable-fact wire queue; non-lifecycle facts shed into an explicit
/// `gap` on saturation, while critical lifecycle facts wait up to
/// [`LIFECYCLE_SEND_TIMEOUT`] before tearing down to avoid silent deadlock.
const FACT_QUEUE_CAP: usize = 256;

/// Bounded live-delta queue; drops immediately when full so child stdout never stalls.
const LIVE_QUEUE_CAP: usize = 64;

/// Maximum UTF-8 bytes per `text.final` fact body (half of the 1 MiB unified
/// frame cap) so huge replies never violate frame limits or break `seq`.
const MAX_TEXT_FACT_BODY_BYTES: usize = DEFAULT_MAX_FRAME_BYTES / 2;

/// Bounded handshake timeout for `initialize` + `session/new` / `session/load`.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

/// Bounded wait before aborting when host stdout is completely stalled on a
/// critical lifecycle fact (`turn.started`, `hook.opened`, `hook.closed`,
/// `turn.ended`, `resume.updated`, `session.ready`).
const LIFECYCLE_SEND_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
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
#[serde(deny_unknown_fields)]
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
    prompt_rpc_id: i64,
    turn_id: String,
    exec_id: String,
    req_id: String,
    accumulated_text: String,
    live_no: u64,
    cancelled: bool,
}

enum SessionPhase {
    Initializing {
        rpc_id: i64,
        open_req_id: String,
        cwd: String,
        resume_id: Option<String>,
        deadline: Instant,
    },
    Opening {
        rpc_id: i64,
        open_req_id: String,
        resume_id: Option<String>,
        deadline: Instant,
    },
    Ready {
        provider_session_id: String,
    },
}

struct SessionRuntime {
    session_id: String,
    child: SupervisedChild,
    peer: AcpPeer,
    phase: SessionPhase,
    active_turn: Option<ActiveTurn>,
    pending_hooks: HashMap<String, PendingHook>,
    pending_gap: Option<(u64, u64)>,
}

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

pub struct Engine {
    boot_epoch: u64,
    outbound: OutboundSender,
    session: Option<SessionRuntime>,
    session_next_seq: HashMap<String, u64>,
    acp_events: Option<mpsc::Receiver<AcpEvent>>,
    seen_req_ids: HashSet<(String, String)>,
    seen_req_order: VecDeque<(String, String)>,
    fatal_abort: bool,
}

impl Engine {
    pub fn new(boot_epoch: u64, outbound: OutboundSender) -> Self {
        Self {
            boot_epoch,
            outbound,
            session: None,
            session_next_seq: HashMap::new(),
            acp_events: None,
            seen_req_ids: HashSet::new(),
            seen_req_order: VecDeque::new(),
            fatal_abort: false,
        }
    }

    pub async fn run(
        mut self,
        mut inbound_rx: mpsc::Receiver<Envelope>,
        mut writer_dead_rx: oneshot::Receiver<()>,
    ) -> bool {
        while !self.fatal_abort {
            let handshake_deadline = self.active_handshake_deadline();
            let has_pending_gap = self
                .session
                .as_ref()
                .is_some_and(|s| s.pending_gap.is_some());

            tokio::select! {
                _ = &mut writer_dead_rx => {
                    // Actual stdout write failed or timed out -> abort and tear down child tree.
                    self.fatal_abort = true;
                    break;
                }
                maybe_env = inbound_rx.recv() => {
                    match maybe_env {
                        Some(env) => self.handle_inbound(env).await,
                        None => break, // stdin EOF -> tear down child trees and exit cleanly.
                    }
                }
                maybe_acp = recv_optional(&mut self.acp_events) => {
                    match maybe_acp {
                        Some(AcpEvent::Notification { method, params }) => {
                            self.handle_acp_notification(&method, params);
                        }
                        Some(AcpEvent::IncomingRequest { method, params, responder }) => {
                            self.handle_acp_request(&method, params, responder).await;
                        }
                        Some(AcpEvent::Response { id, result }) => {
                            self.handle_acp_response(id, result).await;
                        }
                        Some(AcpEvent::Closed) => {
                            self.handle_acp_closed().await;
                        }
                        None => {}
                    }
                }
                _ = sleep_until_optional(handshake_deadline) => {
                    self.handle_handshake_timeout().await;
                }
                permit = reserve_if_pending_gap(&self.outbound.fact_tx, has_pending_gap) => {
                    if let Ok(permit) = permit {
                        self.flush_pending_gap_with_permit(permit);
                    } else {
                        self.fatal_abort = true;
                        break;
                    }
                }
            }
        }

        if let Some(mut sess) = self.session.take() {
            sess.pending_hooks.clear();
            sess.child.kill_tree().await;
        }
        self.fatal_abort
    }

    fn active_handshake_deadline(&self) -> Option<Instant> {
        match self.session.as_ref().map(|s| &s.phase) {
            Some(SessionPhase::Initializing { deadline, .. })
            | Some(SessionPhase::Opening { deadline, .. }) => Some(*deadline),
            _ => None,
        }
    }

    fn flush_pending_gap_with_permit(&mut self, permit: mpsc::OwnedPermit<Vec<u8>>) {
        let Some(sess) = self.session.as_mut() else {
            return;
        };
        let Some((gap_from, gap_to)) = sess.pending_gap else {
            return;
        };
        let gap_seq = gap_to + 1;
        let gap_env = build_gap_envelope(self.boot_epoch, &sess.session_id, gap_from, gap_to);
        if let Ok(bytes) = self.outbound.encode(&gap_env) {
            permit.send(bytes);
            sess.pending_gap = None;
            let next_counter = self
                .session_next_seq
                .entry(sess.session_id.clone())
                .or_insert(1);
            *next_counter = gap_seq + 1;
        }
    }

    async fn handle_inbound(&mut self, env: Envelope) {
        match env.header.kind {
            EnvelopeKind::EngineAck => {
                // ACK is advisory in this minimal slice (never blocks lifecycle or exit).
            }
            EnvelopeKind::Cmd => {
                let Some(req_id) = env.header.req_id.clone() else {
                    return;
                };
                if !self.record_req_id(&env.header.session_id, &req_id) {
                    return; // Hot-process composite (session_id, req_id) retry guard.
                }
                match env.header.event_type.as_deref() {
                    Some("session.open") => self.handle_session_open(env).await,
                    Some("prompt.send") => self.handle_prompt_send(env).await,
                    Some("hook.resolve") => self.handle_hook_resolve(env).await,
                    Some("turn.cancel") => self.handle_turn_cancel(env).await,
                    other => {
                        self.emit_cmd_rejected(
                            &env.header.session_id,
                            Some(req_id),
                            format!("unsupported cmd type: {other:?}"),
                        )
                        .await;
                    }
                }
            }
            _ => {}
        }
    }

    async fn handle_session_open(&mut self, env: Envelope) {
        let session_id = env.header.session_id.clone();
        let req_id = env.header.req_id.clone().unwrap_or_default();

        // Refuse to kill an active running turn or in-flight handshake silently.
        if let Some(existing) = self.session.as_ref() {
            let busy = existing.active_turn.is_some()
                || !matches!(existing.phase, SessionPhase::Ready { .. });
            if busy {
                self.emit_cmd_rejected(
                    &session_id,
                    Some(req_id),
                    "cannot open session while another turn or handshake is active".to_string(),
                )
                .await;
                return;
            }
        }

        let cfg = match serde_json::from_slice::<SessionOpenPayload>(&env.body) {
            Ok(c) => c,
            Err(e) => {
                self.emit_open_failed(
                    &session_id,
                    Some(req_id),
                    format!("invalid session.open JSON: {e}"),
                )
                .await;
                return;
            }
        };

        if let Some(mut prev) = self.session.take() {
            prev.pending_hooks.clear();
            prev.child.kill_tree().await;
            self.acp_events = None;
        }

        let cwd_path = cfg.cwd.as_deref().map(PathBuf::from);
        let (mut child, stdin_file, stdout_file) =
            match SupervisedChild::spawn(&cfg.command, &cfg.args, cwd_path.as_deref()) {
                Ok(v) => v,
                Err(err) => {
                    self.emit_open_failed(&session_id, Some(req_id), err).await;
                    return;
                }
            };

        let (peer, rx) = AcpPeer::spawn(stdout_file, stdin_file);
        let init_rpc_id = match peer.send_request(
            "initialize",
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {},
                "clientInfo": { "name": "polyglot-yingzao", "version": "0.1.0" },
            }),
        ) {
            Ok(id) => id,
            Err(err) => {
                child.kill_tree().await;
                self.emit_open_failed(
                    &session_id,
                    Some(req_id),
                    format!("initialize send failed: {err}"),
                )
                .await;
                return;
            }
        };

        let cwd_str = cfg.cwd.unwrap_or_else(|| ".".to_string());
        let deadline = Instant::now() + HANDSHAKE_TIMEOUT;
        self.session = Some(SessionRuntime {
            session_id,
            child,
            peer,
            phase: SessionPhase::Initializing {
                rpc_id: init_rpc_id,
                open_req_id: req_id,
                cwd: cwd_str,
                resume_id: cfg.resume_id.filter(|s| !s.is_empty()),
                deadline,
            },
            active_turn: None,
            pending_hooks: HashMap::new(),
            pending_gap: None,
        });
        self.acp_events = Some(rx);
    }

    async fn handle_handshake_timeout(&mut self) {
        let Some(mut sess) = self.session.take() else {
            return;
        };
        let req_id = match &sess.phase {
            SessionPhase::Initializing { open_req_id, .. }
            | SessionPhase::Opening { open_req_id, .. } => open_req_id.clone(),
            SessionPhase::Ready { .. } => {
                self.session = Some(sess);
                return;
            }
        };
        let sid = sess.session_id.clone();
        sess.child.kill_tree().await;
        self.acp_events = None;
        self.emit_open_failed(&sid, Some(req_id), "ACP handshake timed out".to_string())
            .await;
    }

    async fn handle_prompt_send(&mut self, env: Envelope) {
        let session_id = env.header.session_id.clone();
        let req_id = env.header.req_id.clone().unwrap_or_default();

        // Strict first-party JSON parsing — no speculative raw-text fallback.
        let payload = match serde_json::from_slice::<PromptSendPayload>(&env.body) {
            Ok(p) => p,
            Err(e) => {
                self.emit_cmd_rejected(
                    &session_id,
                    Some(req_id),
                    format!("invalid prompt.send JSON: {e}"),
                )
                .await;
                return;
            }
        };

        let provider_sid = match self.session.as_ref() {
            Some(s) if s.session_id == session_id && s.active_turn.is_none() => match &s.phase {
                SessionPhase::Ready {
                    provider_session_id,
                } => provider_session_id.clone(),
                _ => {
                    self.emit_cmd_rejected(
                        &session_id,
                        Some(req_id),
                        "session handshake not ready yet".to_string(),
                    )
                    .await;
                    return;
                }
            },
            Some(s) if s.session_id == session_id => {
                self.emit_cmd_rejected(
                    &session_id,
                    Some(req_id),
                    "session is busy with an active turn".to_string(),
                )
                .await;
                return;
            }
            _ => {
                self.emit_cmd_rejected(
                    &session_id,
                    Some(req_id),
                    "session is not open".to_string(),
                )
                .await;
                return;
            }
        };

        let peer = self.session.as_ref().unwrap().peer.clone();
        let prompt_rpc_id = match peer.send_request(
            "session/prompt",
            json!({
                "sessionId": provider_sid,
                "prompt": [{ "type": "text", "text": payload.text }],
            }),
        ) {
            Ok(id) => id,
            Err(err) => {
                self.emit_cmd_rejected(
                    &session_id,
                    Some(req_id),
                    format!("failed to write session/prompt: {err}"),
                )
                .await;
                return;
            }
        };

        let turn_id = Uuid::new_v4().to_string();
        let exec_id = Uuid::new_v4().to_string();

        let mut start_hdr =
            EnvelopeHeader::new(EnvelopeKind::TurnStarted, session_id.clone(), now_ms());
        start_hdr.turn_id = Some(turn_id.clone());
        start_hdr.exec_id = Some(exec_id.clone());
        start_hdr.req_id = Some(req_id.clone());
        if !self.emit_lifecycle_fact(start_hdr, Vec::new()).await {
            return;
        }

        if let Some(sess) = self.session.as_mut() {
            sess.active_turn = Some(ActiveTurn {
                prompt_rpc_id,
                turn_id,
                exec_id,
                req_id,
                accumulated_text: String::new(),
                live_no: 0,
                cancelled: false,
            });
        }
    }

    async fn handle_hook_resolve(&mut self, env: Envelope) {
        let session_id = env.header.session_id.clone();
        let req_id = env.header.req_id.clone();

        // Strict first-party JSON parsing — never silently coerce malformed JSON to cancel.
        let response_val: Value = match serde_json::from_slice(&env.body) {
            Ok(v) => v,
            Err(e) => {
                self.emit_cmd_rejected(
                    &session_id,
                    req_id,
                    format!("invalid hook.resolve JSON: {e}"),
                )
                .await;
                return;
            }
        };

        let Some(hook_id) = env.header.hook_id.clone() else {
            return;
        };
        let removed = {
            let Some(sess) = self.session.as_mut() else {
                self.emit_cmd_rejected(&session_id, req_id, "no open session".to_string())
                    .await;
                return;
            };
            if sess.session_id != session_id {
                self.emit_cmd_rejected(&session_id, req_id, "session mismatch".to_string())
                    .await;
                return;
            }
            let valid = sess.pending_hooks.get(&hook_id).is_some_and(|hook| {
                env.header.exec_id.as_deref() == Some(hook.exec_id.as_str())
                    && env.header.hook_kind == Some(hook.hook_kind)
                    && sess
                        .active_turn
                        .as_ref()
                        .is_some_and(|t| t.exec_id == hook.exec_id)
            });
            if !valid {
                None
            } else {
                sess.pending_hooks.remove(&hook_id)
            }
        };

        let Some(hook) = removed else {
            self.emit_cmd_rejected(
                &session_id,
                req_id,
                format!("hook \"{hook_id}\" not open on active execution"),
            )
            .await;
            return;
        };

        if let Err(err) = hook.responder.reply_result(response_val) {
            self.emit_cmd_rejected(
                &session_id,
                req_id,
                format!("failed to reply to ACP permission request: {err}"),
            )
            .await;
            return;
        }

        let mut closed_hdr = EnvelopeHeader::new(EnvelopeKind::HookClosed, session_id, now_ms());
        closed_hdr.turn_id = Some(hook.turn_id);
        closed_hdr.exec_id = Some(hook.exec_id);
        closed_hdr.hook_id = Some(hook_id);
        closed_hdr.hook_kind = Some(hook.hook_kind);
        let _ = self.emit_lifecycle_fact(closed_hdr, Vec::new()).await;
    }

    async fn handle_turn_cancel(&mut self, env: Envelope) {
        let session_id = env.header.session_id.clone();
        let req_id = env.header.req_id.clone();
        let Some(target_exec_id) = env.header.exec_id.as_deref() else {
            self.emit_cmd_rejected(
                &session_id,
                req_id,
                "turn.cancel requires exec_id to prevent cancelling a newer turn".to_string(),
            )
            .await;
            return;
        };

        let cancel_target = {
            let Some(sess) = self.session.as_ref() else {
                self.emit_cmd_rejected(&session_id, req_id, "no open session".to_string())
                    .await;
                return;
            };
            if sess.session_id != session_id {
                self.emit_cmd_rejected(&session_id, req_id, "session mismatch".to_string())
                    .await;
                return;
            }
            let matched = sess
                .active_turn
                .as_ref()
                .filter(|t| t.exec_id == target_exec_id);
            match (matched, &sess.phase) {
                (
                    Some(turn),
                    SessionPhase::Ready {
                        provider_session_id,
                    },
                ) => {
                    if turn.cancelled {
                        return; // Cancel already in flight for this exec_id; avoid flooding child stdin.
                    }
                    Some((sess.peer.clone(), provider_session_id.clone()))
                }
                _ => None,
            }
        };

        let Some((peer, provider_sid)) = cancel_target else {
            self.emit_cmd_rejected(
                &session_id,
                req_id,
                format!("exec_id \"{target_exec_id}\" is not active"),
            )
            .await;
            return;
        };

        // Enqueue session/cancel BEFORE mutating turn state or clearing pending hooks.
        if let Err(err) = peer.notify("session/cancel", json!({ "sessionId": provider_sid })) {
            self.emit_cmd_rejected(&session_id, req_id, format!("cancel notify failed: {err}"))
                .await;
            return;
        }

        if let Some(sess) = self.session.as_mut() {
            if let Some(turn) = sess
                .active_turn
                .as_mut()
                .filter(|t| t.exec_id == target_exec_id)
            {
                turn.cancelled = true;
                sess.pending_hooks.clear();
            }
        }
    }

    fn handle_acp_notification(&mut self, method: &str, params: Option<Value>) {
        // Notifications during session/load history replay are drained cleanly here
        // without blocking the single FIFO reader.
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
        if update.get("sessionUpdate").and_then(Value::as_str) != Some("agent_message_chunk") {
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
            .try_send_live(&Envelope::new(live_hdr, text.as_bytes().to_vec()));
    }

    async fn handle_acp_request(
        &mut self,
        method: &str,
        params: Option<Value>,
        responder: RequestResponder,
    ) {
        if method != "session/request_permission" {
            let _ = responder.reply_error(-32601, &format!("unsupported client method: {method}"));
            return;
        }
        let Some((session_id, turn_id, exec_id)) = self.session.as_ref().and_then(|s| {
            s.active_turn
                .as_ref()
                .map(|t| (s.session_id.clone(), t.turn_id.clone(), t.exec_id.clone()))
        }) else {
            let _ = responder.reply_error(-32000, "no active turn");
            return;
        };

        let body = serde_json::to_vec(&params.unwrap_or(Value::Null)).unwrap_or_default();
        let hook_id = Uuid::new_v4().to_string();

        // Pre-validate size budget BEFORE registering the hook or allocating seq!
        let mut open_hdr =
            EnvelopeHeader::new(EnvelopeKind::HookOpened, session_id.clone(), now_ms());
        open_hdr.turn_id = Some(turn_id.clone());
        open_hdr.exec_id = Some(exec_id.clone());
        open_hdr.hook_id = Some(hook_id.clone());
        open_hdr.hook_kind = Some(HookKind::Approval);
        open_hdr.boot_epoch = Some(self.boot_epoch);
        open_hdr.seq = Some(1); // placeholder for budget validation only
        if let Err(err) = self
            .outbound
            .encode(&Envelope::new(open_hdr.clone(), body.clone()))
        {
            let _ = responder.reply_error(
                -32000,
                &format!("permission payload exceeds frame limit: {err}"),
            );
            self.emit_cmd_rejected(
                &session_id,
                None,
                format!("hook.opened exceeded frame limit and was rejected: {err}"),
            )
            .await;
            return;
        }

        if let Some(sess) = self.session.as_mut() {
            sess.pending_hooks.insert(
                hook_id,
                PendingHook {
                    exec_id,
                    turn_id,
                    hook_kind: HookKind::Approval,
                    responder,
                },
            );
        }

        let _ = self.emit_lifecycle_fact(open_hdr, body).await;
    }

    async fn handle_acp_response(&mut self, id: i64, result: Result<Value, String>) {
        // 1. Check handshake phases first.
        let phase_action = match self.session.as_ref().map(|s| &s.phase) {
            Some(SessionPhase::Initializing {
                rpc_id,
                open_req_id,
                cwd,
                resume_id,
                deadline,
            }) if *rpc_id == id => Some((
                0u8,
                open_req_id.clone(),
                cwd.clone(),
                resume_id.clone(),
                *deadline,
            )),
            Some(SessionPhase::Opening {
                rpc_id,
                open_req_id,
                resume_id,
                deadline,
            }) if *rpc_id == id => Some((
                1u8,
                open_req_id.clone(),
                String::new(),
                resume_id.clone(),
                *deadline,
            )),
            _ => None,
        };

        if let Some((stage, open_req_id, cwd, resume_id, deadline)) = phase_action {
            if stage == 0 {
                // `initialize` response.
                if let Err(err) = result {
                    self.abort_opening(open_req_id, format!("initialize failed: {err}"))
                        .await;
                    return;
                }
                let peer = self.session.as_ref().unwrap().peer.clone();
                let rpc_res = if let Some(ref rid) = resume_id {
                    peer.send_request(
                        "session/load",
                        json!({ "sessionId": rid, "cwd": cwd, "mcpServers": [] }),
                    )
                } else {
                    peer.send_request("session/new", json!({ "cwd": cwd, "mcpServers": [] }))
                };
                match rpc_res {
                    Ok(open_rpc_id) => {
                        if let Some(sess) = self.session.as_mut() {
                            sess.phase = SessionPhase::Opening {
                                rpc_id: open_rpc_id,
                                open_req_id,
                                resume_id,
                                deadline,
                            };
                        }
                    }
                    Err(err) => {
                        self.abort_opening(
                            open_req_id,
                            format!("session open RPC send failed: {err}"),
                        )
                        .await;
                    }
                }
                return;
            } else {
                // `session/new` or `session/load` response.
                let provider_sid = match result {
                    Ok(val) => val
                        .get("sessionId")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned)
                        .or(resume_id)
                        .filter(|s| !s.is_empty()),
                    Err(err) => {
                        self.abort_opening(
                            open_req_id,
                            format!("session open/load failed (turn not started): {err}"),
                        )
                        .await;
                        return;
                    }
                };
                let Some(provider_sid) = provider_sid else {
                    self.abort_opening(
                        open_req_id,
                        "provider returned empty sessionId".to_string(),
                    )
                    .await;
                    return;
                };

                let (session_id, child_pid) = {
                    let sess = self.session.as_mut().unwrap();
                    sess.phase = SessionPhase::Ready {
                        provider_session_id: provider_sid.clone(),
                    };
                    (sess.session_id.clone(), sess.child.pid())
                };

                let resume_hdr =
                    EnvelopeHeader::new(EnvelopeKind::ResumeUpdated, session_id.clone(), now_ms());
                if !self
                    .emit_lifecycle_fact(resume_hdr, provider_sid.clone().into_bytes())
                    .await
                {
                    return;
                }

                let mut ready_hdr =
                    EnvelopeHeader::new(EnvelopeKind::EvtFact, session_id, now_ms());
                ready_hdr.event_type = Some("session.ready".to_string());
                ready_hdr.req_id = Some(open_req_id);
                let ready_body = json!({
                    "providerSessionId": provider_sid,
                    "childPid": child_pid,
                })
                .to_string()
                .into_bytes();
                let _ = self.emit_lifecycle_fact(ready_hdr, ready_body).await;
                return;
            }
        }

        // 2. Check active `session/prompt` response (guaranteed AFTER all preceding notifications).
        let finished_turn = self.session.as_mut().and_then(|sess| {
            if sess
                .active_turn
                .as_ref()
                .is_some_and(|t| t.prompt_rpc_id == id)
            {
                sess.pending_hooks.clear();
                sess.active_turn
                    .take()
                    .map(|turn| (sess.session_id.clone(), turn))
            } else {
                None
            }
        });

        let Some((session_id, turn)) = finished_turn else {
            return;
        };

        if !turn.accumulated_text.is_empty() {
            for chunk in split_utf8_chunks(&turn.accumulated_text, MAX_TEXT_FACT_BODY_BYTES) {
                let mut fact_hdr =
                    EnvelopeHeader::new(EnvelopeKind::EvtFact, session_id.clone(), now_ms());
                fact_hdr.event_type = Some("text.final".to_string());
                fact_hdr.turn_id = Some(turn.turn_id.clone());
                fact_hdr.exec_id = Some(turn.exec_id.clone());
                self.emit_best_effort_fact(fact_hdr, chunk.as_bytes().to_vec());
            }
        }

        let terminal = match (&result, turn.cancelled) {
            (_, true) => TerminalStatus::Cancelled,
            (Ok(val), false) => match val.get("stopReason").and_then(Value::as_str) {
                Some("cancelled") => TerminalStatus::Cancelled,
                _ => TerminalStatus::Completed,
            },
            (Err(_), false) => TerminalStatus::Failed,
        };

        let mut end_hdr = EnvelopeHeader::new(EnvelopeKind::TurnEnded, session_id, now_ms());
        end_hdr.turn_id = Some(turn.turn_id);
        end_hdr.exec_id = Some(turn.exec_id);
        end_hdr.req_id = if turn.req_id.is_empty() {
            None
        } else {
            Some(turn.req_id)
        };
        end_hdr.terminal = Some(terminal);
        end_hdr.bg_open = Some(false);
        let _ = self.emit_lifecycle_fact(end_hdr, Vec::new()).await;
    }

    async fn abort_opening(&mut self, open_req_id: String, reason: String) {
        if let Some(mut sess) = self.session.take() {
            let sid = sess.session_id.clone();
            sess.child.kill_tree().await;
            self.acp_events = None;
            self.emit_open_failed(&sid, Some(open_req_id), reason).await;
        }
    }

    async fn handle_acp_closed(&mut self) {
        self.acp_events = None;
        let Some(mut sess) = self.session.take() else {
            return;
        };
        sess.pending_hooks.clear();

        // Always tear down the entire child process tree on unexpected close so
        // no dead session remains Ready and no grandchildren survive.
        let sid = sess.session_id.clone();
        let phase_open_req = match &sess.phase {
            SessionPhase::Initializing { open_req_id, .. }
            | SessionPhase::Opening { open_req_id, .. } => Some(open_req_id.clone()),
            SessionPhase::Ready { .. } => None,
        };
        let active_turn = sess.active_turn.take();
        sess.child.kill_tree().await;

        if let Some(req_id) = phase_open_req {
            self.emit_open_failed(
                &sid,
                Some(req_id),
                "ACP child closed during handshake".to_string(),
            )
            .await;
            return;
        }

        if let Some(turn) = active_turn {
            let mut end_hdr = EnvelopeHeader::new(EnvelopeKind::TurnEnded, sid, now_ms());
            end_hdr.turn_id = Some(turn.turn_id);
            end_hdr.exec_id = Some(turn.exec_id);
            end_hdr.req_id = if turn.req_id.is_empty() {
                None
            } else {
                Some(turn.req_id)
            };
            end_hdr.terminal = Some(TerminalStatus::Unknown);
            end_hdr.bg_open = Some(false);
            let _ = self.emit_lifecycle_fact(end_hdr, Vec::new()).await;
        }
    }

    async fn emit_open_failed(&mut self, session_id: &str, req_id: Option<String>, error: String) {
        let mut hdr = EnvelopeHeader::new(EnvelopeKind::EvtFact, session_id.to_string(), now_ms());
        hdr.event_type = Some("session.open_failed".to_string());
        hdr.req_id = req_id;
        let body = json!({ "error": error }).to_string().into_bytes();
        let _ = self.emit_lifecycle_fact(hdr, body).await;
    }

    async fn emit_cmd_rejected(
        &mut self,
        session_id: &str,
        req_id: Option<String>,
        reason: String,
    ) {
        let mut hdr = EnvelopeHeader::new(EnvelopeKind::EvtFact, session_id.to_string(), now_ms());
        hdr.event_type = Some("cmd.rejected".to_string());
        hdr.req_id = req_id;
        let body = json!({ "reason": reason }).to_string().into_bytes();
        let _ = self.emit_lifecycle_fact(hdr, body).await;
    }

    /// Emits a non-lifecycle fact non-blockingly; on queue saturation, tracks
    /// an explicit `gap` range that is proactively drained as soon as capacity
    /// returns.
    fn emit_best_effort_fact(&mut self, mut header: EnvelopeHeader, body: Vec<u8>) {
        let sid = header.session_id.clone();
        if let Some(sess) = self.session.as_mut().filter(|s| s.session_id == sid) {
            if let Some((gap_from, gap_to)) = sess.pending_gap {
                let gap_seq = gap_to + 1;
                let gap_env = build_gap_envelope(self.boot_epoch, &sid, gap_from, gap_to);
                if let Ok(bytes) = self.outbound.encode(&gap_env) {
                    if self.outbound.fact_tx.try_send(bytes).is_ok() {
                        sess.pending_gap = None;
                        *self.session_next_seq.entry(sid.clone()).or_insert(1) = gap_seq + 1;
                    } else {
                        let next_counter = self.session_next_seq.entry(sid).or_insert(1);
                        let dropped = *next_counter;
                        *next_counter += 1;
                        sess.pending_gap = Some((gap_from, dropped));
                        return;
                    }
                }
            }
        }

        let seq = {
            let entry = self.session_next_seq.entry(sid.clone()).or_insert(1);
            let s = *entry;
            *entry += 1;
            s
        };
        header.boot_epoch = Some(self.boot_epoch);
        header.seq = Some(seq);
        let Ok(bytes) = self.outbound.encode(&Envelope::new(header, body)) else {
            if let Some(sess) = self.session.as_mut().filter(|s| s.session_id == sid) {
                sess.pending_gap = Some(match sess.pending_gap {
                    Some((from, _)) => (from, seq),
                    None => (seq, seq),
                });
            }
            return;
        };
        if self.outbound.fact_tx.try_send(bytes).is_err() {
            if let Some(sess) = self.session.as_mut().filter(|s| s.session_id == sid) {
                sess.pending_gap = Some(match sess.pending_gap {
                    Some((from, _)) => (from, seq),
                    None => (seq, seq),
                });
            }
        }
    }

    /// Emits a critical lifecycle fact (flushing any pending `gap` first) with a
    /// bounded send timeout. If host stdout is permanently wedged or encoding
    /// fails, sets `fatal_abort` so `yingzao-acpd` tears down cleanly and host
    /// sees EOF instead of hanging on a lost approval or terminal state.
    async fn emit_lifecycle_fact(&mut self, mut header: EnvelopeHeader, body: Vec<u8>) -> bool {
        let sid = header.session_id.clone();

        // Flush pending gap before any lifecycle fact so seq stays strictly contiguous.
        if let Some((gap_from, gap_to)) = self
            .session
            .as_ref()
            .filter(|s| s.session_id == sid)
            .and_then(|s| s.pending_gap)
        {
            let gap_seq = gap_to + 1;
            let gap_env = build_gap_envelope(self.boot_epoch, &sid, gap_from, gap_to);
            let Ok(gap_bytes) = self.outbound.encode(&gap_env) else {
                self.fatal_abort = true;
                return false;
            };
            if tokio::time::timeout(
                LIFECYCLE_SEND_TIMEOUT,
                self.outbound.fact_tx.send(gap_bytes),
            )
            .await
            .map_or(true, |r| r.is_err())
            {
                self.fatal_abort = true;
                return false;
            }
            if let Some(sess) = self.session.as_mut().filter(|s| s.session_id == sid) {
                sess.pending_gap = None;
            }
            *self.session_next_seq.entry(sid.clone()).or_insert(1) = gap_seq + 1;
        }

        let seq = {
            let entry = self.session_next_seq.entry(sid).or_insert(1);
            let s = *entry;
            *entry += 1;
            s
        };
        header.boot_epoch = Some(self.boot_epoch);
        header.seq = Some(seq);
        let Ok(bytes) = self.outbound.encode(&Envelope::new(header, body)) else {
            self.fatal_abort = true;
            return false;
        };
        if tokio::time::timeout(LIFECYCLE_SEND_TIMEOUT, self.outbound.fact_tx.send(bytes))
            .await
            .map_or(true, |r| r.is_err())
        {
            self.fatal_abort = true;
            return false;
        }
        true
    }

    fn record_req_id(&mut self, session_id: &str, req_id: &str) -> bool {
        let key = (session_id.to_string(), req_id.to_string());
        if self.seen_req_ids.contains(&key) {
            return false;
        }
        if self.seen_req_order.len() >= IDEMPOTENCY_WINDOW_CAP {
            if let Some(old) = self.seen_req_order.pop_front() {
                self.seen_req_ids.remove(&old);
            }
        }
        self.seen_req_ids.insert(key.clone());
        self.seen_req_order.push_back(key);
        true
    }
}

fn build_gap_envelope(boot_epoch: u64, session_id: &str, gap_from: u64, gap_to: u64) -> Envelope {
    let mut hdr = EnvelopeHeader::new(EnvelopeKind::Gap, session_id.to_string(), now_ms());
    hdr.boot_epoch = Some(boot_epoch);
    hdr.seq = Some(gap_to + 1);
    hdr.gap_from = Some(gap_from);
    hdr.gap_to = Some(gap_to);
    Envelope::new(hdr, Vec::new())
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

async fn sleep_until_optional(deadline: Option<Instant>) {
    match deadline {
        Some(t) => tokio::time::sleep_until(t).await,
        None => std::future::pending().await,
    }
}

async fn reserve_if_pending_gap(
    tx: &mpsc::Sender<Vec<u8>>,
    has_pending_gap: bool,
) -> Result<mpsc::OwnedPermit<Vec<u8>>, mpsc::error::SendError<()>> {
    if !has_pending_gap {
        return std::future::pending().await;
    }
    tx.clone().reserve_owned().await
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
