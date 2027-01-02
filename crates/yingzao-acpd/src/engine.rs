//! Single-owner minimal Yingzao session engine bridging `v2.1` envelopes to a
//! supervised ACP child process over ONE strictly-ordered ACP event channel.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use uuid::Uuid;
use yingzao_envelope::{Envelope, EnvelopeHeader, EnvelopeKind, HookKind, TerminalStatus};

use crate::acp_peer::{AcpEvent, AcpPeer, RequestResponder};
use crate::acp_protocol::{
    build_initialize_params, build_permission_cancelled_result, build_session_cancel_params,
    build_session_open_request, build_session_prompt_params, extract_agent_text_delta,
    extract_provider_session_id, parse_hook_resolve, parse_prompt_send, parse_session_open,
    resolve_prompt_terminal,
};
use crate::delivery::{
    now_ms, split_utf8_chunks, DeliveryState, OutboundSender, MAX_TEXT_FACT_BODY_BYTES,
};
use crate::process::SupervisedChild;

/// Bounded per-process idempotency window (hot-process retry guard).
const IDEMPOTENCY_WINDOW_CAP: usize = 256;

/// Bounded handshake timeout for `initialize` + `session/new` / `session/load`.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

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
    current_message_id: Option<String>,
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
}

pub struct Engine {
    delivery: DeliveryState,
    session: Option<SessionRuntime>,
    acp_events: Option<mpsc::Receiver<AcpEvent>>,
    seen_req_ids: HashSet<(String, String)>,
    seen_req_order: VecDeque<(String, String)>,
    fatal_abort: bool,
}

impl Engine {
    pub fn new(boot_epoch: u64, outbound: OutboundSender) -> Self {
        Self {
            delivery: DeliveryState::new(boot_epoch, outbound),
            session: None,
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
            let pending_gap_sid = self
                .session
                .as_ref()
                .filter(|s| self.delivery.has_pending_gap(&s.session_id))
                .map(|s| s.session_id.clone());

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
                permit = self.delivery.reserve_if_pending_gap(pending_gap_sid.is_some()) => {
                    match (permit, pending_gap_sid) {
                        (Ok(permit), Some(sid)) => {
                            self.delivery.flush_pending_gap_with_permit(&sid, permit);
                        }
                        (Err(_), _) => {
                            self.fatal_abort = true;
                            break;
                        }
                        _ => {}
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

    async fn emit_lifecycle(&mut self, header: EnvelopeHeader, body: Vec<u8>) -> bool {
        let ok = self.delivery.emit_lifecycle_fact(header, body).await;
        if !ok {
            self.fatal_abort = true;
        }
        ok
    }

    async fn emit_open_failed(&mut self, session_id: &str, req_id: Option<String>, error: String) {
        if !self
            .delivery
            .emit_open_failed(session_id, req_id, error)
            .await
        {
            self.fatal_abort = true;
        }
    }

    async fn emit_cmd_rejected(
        &mut self,
        session_id: &str,
        req_id: Option<String>,
        reason: String,
    ) {
        if !self
            .delivery
            .emit_cmd_rejected(session_id, req_id, reason)
            .await
        {
            self.fatal_abort = true;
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

        let cfg = match parse_session_open(&env.body) {
            Ok(c) => c,
            Err(err) => {
                self.emit_open_failed(&session_id, Some(req_id), err).await;
                return;
            }
        };

        if let Some(mut prev) = self.session.take() {
            self.delivery.clear_pending_gap(&prev.session_id);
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
        let init_rpc_id = match peer.send_request("initialize", build_initialize_params()) {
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
        self.delivery.clear_pending_gap(&sid);
        sess.child.kill_tree().await;
        self.acp_events = None;
        self.emit_open_failed(&sid, Some(req_id), "ACP handshake timed out".to_string())
            .await;
    }

    async fn handle_prompt_send(&mut self, env: Envelope) {
        let session_id = env.header.session_id.clone();
        let req_id = env.header.req_id.clone().unwrap_or_default();

        let payload = match parse_prompt_send(&env.body) {
            Ok(p) => p,
            Err(err) => {
                self.emit_cmd_rejected(&session_id, Some(req_id), err).await;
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
            build_session_prompt_params(&provider_sid, &payload.text),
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
        if !self.emit_lifecycle(start_hdr, Vec::new()).await {
            return;
        }

        if let Some(sess) = self.session.as_mut() {
            sess.active_turn = Some(ActiveTurn {
                prompt_rpc_id,
                turn_id,
                exec_id,
                req_id,
                current_message_id: None,
                accumulated_text: String::new(),
                live_no: 0,
                cancelled: false,
            });
        }
    }

    async fn handle_hook_resolve(&mut self, env: Envelope) {
        let session_id = env.header.session_id.clone();
        let req_id = env.header.req_id.clone();

        let response_val = match parse_hook_resolve(&env.body) {
            Ok(v) => v,
            Err(err) => {
                self.emit_cmd_rejected(&session_id, req_id, err).await;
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
            // Core already committed this hook.resolve and the responder was
            // consumed while child stdin is full/closed. Close this hook and
            // tear down the wedged child execution cleanly so no unrecoverable
            // approval or stuck turn remains.
            let mut closed_hdr =
                EnvelopeHeader::new(EnvelopeKind::HookClosed, session_id.clone(), now_ms());
            closed_hdr.turn_id = Some(hook.turn_id);
            closed_hdr.exec_id = Some(hook.exec_id);
            closed_hdr.hook_id = Some(hook_id);
            closed_hdr.hook_kind = Some(hook.hook_kind);
            if !self.emit_lifecycle(closed_hdr, Vec::new()).await {
                return;
            }
            self.emit_cmd_rejected(
                &session_id,
                req_id,
                format!("failed to reply to ACP permission request (tearing down session): {err}"),
            )
            .await;
            if !self.fatal_abort {
                self.handle_acp_closed().await;
            }
            return;
        }

        let mut closed_hdr = EnvelopeHeader::new(EnvelopeKind::HookClosed, session_id, now_ms());
        closed_hdr.turn_id = Some(hook.turn_id);
        closed_hdr.exec_id = Some(hook.exec_id);
        closed_hdr.hook_id = Some(hook_id);
        closed_hdr.hook_kind = Some(hook.hook_kind);
        let _ = self.emit_lifecycle(closed_hdr, Vec::new()).await;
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
                    let open_hooks = std::mem::take(&mut sess.pending_hooks);
                    Some((sess.peer.clone(), provider_session_id.clone(), open_hooks))
                }
                _ => None,
            }
        };

        let Some((peer, provider_sid, open_hooks)) = cancel_target else {
            self.emit_cmd_rejected(
                &session_id,
                req_id,
                format!("exec_id \"{target_exec_id}\" is not active"),
            )
            .await;
            return;
        };

        let had_open_hooks = !open_hooks.is_empty();
        if had_open_hooks {
            // Reply with standard ACP `{outcome: {outcome: "cancelled"}}` BEFORE
            // sending `session/cancel` so providers like Codex exit cleanly with
            // zero RequestError stderr noise.
            let mut sorted: Vec<(String, PendingHook)> = open_hooks.into_iter().collect();
            sorted.sort_by(|a, b| a.0.cmp(&b.0));
            let mut any_reply_failed = false;
            for (hook_id, hook) in sorted {
                let turn_id = hook.turn_id;
                let exec_id = hook.exec_id;
                let hook_kind = hook.hook_kind;
                if hook
                    .responder
                    .reply_result(build_permission_cancelled_result())
                    .is_err()
                {
                    any_reply_failed = true;
                }
                let mut closed_hdr =
                    EnvelopeHeader::new(EnvelopeKind::HookClosed, session_id.clone(), now_ms());
                closed_hdr.turn_id = Some(turn_id);
                closed_hdr.exec_id = Some(exec_id);
                closed_hdr.hook_id = Some(hook_id);
                closed_hdr.hook_kind = Some(hook_kind);
                if !self.emit_lifecycle(closed_hdr, Vec::new()).await {
                    return;
                }
            }
            if any_reply_failed {
                self.emit_cmd_rejected(
                    &session_id,
                    req_id,
                    "failed to cancel pending permission hook (tearing down session)".to_string(),
                )
                .await;
                if !self.fatal_abort {
                    self.handle_acp_closed().await;
                }
                return;
            }
        }

        if let Err(err) = peer.notify("session/cancel", build_session_cancel_params(&provider_sid))
        {
            self.emit_cmd_rejected(&session_id, req_id, format!("cancel notify failed: {err}"))
                .await;
            if had_open_hooks && !self.fatal_abort {
                // Pending hooks were already replied/closed while child stdin failed;
                // tear down the wedged execution cleanly instead of stranding the turn.
                self.handle_acp_closed().await;
            }
            return;
        }

        if let Some(sess) = self.session.as_mut() {
            if let Some(turn) = sess
                .active_turn
                .as_mut()
                .filter(|t| t.exec_id == target_exec_id)
            {
                turn.cancelled = true;
            }
        }
    }

    fn handle_acp_notification(&mut self, method: &str, params: Option<Value>) {
        let Some(delta) = extract_agent_text_delta(method, params.as_ref()) else {
            return;
        };
        let (prev_text, session_id, turn_id, exec_id, live_no) = {
            let Some(sess) = self.session.as_mut() else {
                return;
            };
            let Some(turn) = sess.active_turn.as_mut() else {
                return;
            };

            let boundary_changed = match (turn.current_message_id.as_deref(), delta.message_id) {
                (Some(prev), Some(next)) if prev != next => true,
                (None, Some(_)) if !turn.accumulated_text.is_empty() => true,
                _ => false,
            };
            let prev_text = if boundary_changed && !turn.accumulated_text.is_empty() {
                Some(std::mem::take(&mut turn.accumulated_text))
            } else {
                None
            };
            if let Some(next_id) = delta.message_id {
                if turn.current_message_id.as_deref() != Some(next_id) {
                    turn.current_message_id = Some(next_id.to_string());
                }
            }

            turn.accumulated_text.push_str(delta.text);
            turn.live_no += 1;
            (
                prev_text,
                sess.session_id.clone(),
                turn.turn_id.clone(),
                turn.exec_id.clone(),
                turn.live_no,
            )
        };

        if let Some(text) = prev_text {
            self.flush_turn_text(&session_id, &turn_id, &exec_id, &text);
        }
        self.delivery
            .emit_live_text_delta(&session_id, &turn_id, &exec_id, live_no, delta.text);
    }

    fn flush_turn_text(&mut self, session_id: &str, turn_id: &str, exec_id: &str, text: &str) {
        for chunk in split_utf8_chunks(text, MAX_TEXT_FACT_BODY_BYTES) {
            let mut fact_hdr =
                EnvelopeHeader::new(EnvelopeKind::EvtFact, session_id.to_string(), now_ms());
            fact_hdr.event_type = Some("text.final".to_string());
            fact_hdr.turn_id = Some(turn_id.to_string());
            fact_hdr.exec_id = Some(exec_id.to_string());
            self.delivery
                .emit_best_effort_fact(fact_hdr, chunk.as_bytes().to_vec());
        }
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

        // Pre-validate size budget BEFORE registering the hook or allocating seq.
        let mut open_hdr =
            EnvelopeHeader::new(EnvelopeKind::HookOpened, session_id.clone(), now_ms());
        open_hdr.turn_id = Some(turn_id.clone());
        open_hdr.exec_id = Some(exec_id.clone());
        open_hdr.hook_id = Some(hook_id.clone());
        open_hdr.hook_kind = Some(HookKind::Approval);
        open_hdr.boot_epoch = Some(self.delivery.boot_epoch());
        open_hdr.seq = Some(1); // placeholder for budget validation only
        if let Err(err) = self
            .delivery
            .prevalidate_frame(&Envelope::new(open_hdr.clone(), body.clone()))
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

        let _ = self.emit_lifecycle(open_hdr, body).await;
    }

    async fn handle_acp_response(&mut self, id: i64, result: Result<Value, String>) {
        match self.session.as_ref().map(|s| &s.phase) {
            Some(SessionPhase::Initializing {
                rpc_id,
                open_req_id,
                cwd,
                resume_id,
                deadline,
            }) if *rpc_id == id => {
                let (open_req_id, cwd, resume_id, deadline) = (
                    open_req_id.clone(),
                    cwd.clone(),
                    resume_id.clone(),
                    *deadline,
                );
                self.handle_initialize_response(open_req_id, cwd, resume_id, deadline, result)
                    .await;
            }
            Some(SessionPhase::Opening {
                rpc_id,
                open_req_id,
                resume_id,
                ..
            }) if *rpc_id == id => {
                let (open_req_id, resume_id) = (open_req_id.clone(), resume_id.clone());
                self.handle_session_open_response(open_req_id, resume_id, result)
                    .await;
            }
            _ => {
                self.handle_prompt_response(id, result).await;
            }
        }
    }

    async fn handle_initialize_response(
        &mut self,
        open_req_id: String,
        cwd: String,
        resume_id: Option<String>,
        deadline: Instant,
        result: Result<Value, String>,
    ) {
        if let Err(err) = result {
            self.abort_opening(open_req_id, format!("initialize failed: {err}"))
                .await;
            return;
        }
        let peer = self.session.as_ref().unwrap().peer.clone();
        let (method, params) = build_session_open_request(&cwd, resume_id.as_deref());
        match peer.send_request(method, params) {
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
                self.abort_opening(open_req_id, format!("session open RPC send failed: {err}"))
                    .await;
            }
        }
    }

    async fn handle_session_open_response(
        &mut self,
        open_req_id: String,
        resume_id: Option<String>,
        result: Result<Value, String>,
    ) {
        let provider_sid = match extract_provider_session_id(result, resume_id) {
            Ok(sid) => sid,
            Err(err) => {
                self.abort_opening(open_req_id, err).await;
                return;
            }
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
            .emit_lifecycle(resume_hdr, provider_sid.clone().into_bytes())
            .await
        {
            return;
        }

        let mut ready_hdr = EnvelopeHeader::new(EnvelopeKind::EvtFact, session_id, now_ms());
        ready_hdr.event_type = Some("session.ready".to_string());
        ready_hdr.req_id = Some(open_req_id);
        let ready_body = json!({
            "providerSessionId": provider_sid,
            "childPid": child_pid,
        })
        .to_string()
        .into_bytes();
        let _ = self.emit_lifecycle(ready_hdr, ready_body).await;
    }

    async fn handle_prompt_response(&mut self, id: i64, result: Result<Value, String>) {
        // Guaranteed by single-FIFO AcpPeer to arrive AFTER all preceding notifications.
        let finished_turn = self.session.as_mut().and_then(|sess| {
            if sess
                .active_turn
                .as_ref()
                .is_some_and(|t| t.prompt_rpc_id == id)
            {
                let abandoned_hooks = std::mem::take(&mut sess.pending_hooks);
                sess.active_turn
                    .take()
                    .map(|turn| (sess.session_id.clone(), turn, abandoned_hooks))
            } else {
                None
            }
        });

        let Some((session_id, turn, abandoned_hooks)) = finished_turn else {
            return;
        };

        // Always emit explicit hook.closed for any unanswered parallel hooks
        // BEFORE turn.ended (e.g. when a provider aborts a parallel tool batch
        // immediately after one hook is denied).
        if !self.close_pending_hooks(&session_id, abandoned_hooks).await {
            return;
        }

        if !turn.accumulated_text.is_empty() {
            self.flush_turn_text(
                &session_id,
                &turn.turn_id,
                &turn.exec_id,
                &turn.accumulated_text,
            );
        }

        let terminal = resolve_prompt_terminal(&result, turn.cancelled);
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
        let _ = self.emit_lifecycle(end_hdr, Vec::new()).await;
    }

    async fn abort_opening(&mut self, open_req_id: String, reason: String) {
        if let Some(mut sess) = self.session.take() {
            let sid = sess.session_id.clone();
            self.delivery.clear_pending_gap(&sid);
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

        // Always tear down the entire child process tree on unexpected close so
        // no dead session remains Ready and no grandchildren survive.
        let sid = sess.session_id.clone();
        self.delivery.clear_pending_gap(&sid);
        let abandoned_hooks = std::mem::take(&mut sess.pending_hooks);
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
            if !self.close_pending_hooks(&sid, abandoned_hooks).await {
                return;
            }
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
            let _ = self.emit_lifecycle(end_hdr, Vec::new()).await;
        }
    }

    async fn close_pending_hooks(
        &mut self,
        session_id: &str,
        hooks: HashMap<String, PendingHook>,
    ) -> bool {
        if hooks.is_empty() {
            return true;
        }
        let mut sorted: Vec<(String, PendingHook)> = hooks.into_iter().collect();
        sorted.sort_by(|a, b| a.0.cmp(&b.0));
        for (hook_id, hook) in sorted {
            // Dropping `hook` attempts a best-effort non-blocking (`try_send`)
            // JSON-RPC error reply via RequestResponder::drop.
            let turn_id = hook.turn_id.clone();
            let exec_id = hook.exec_id.clone();
            let hook_kind = hook.hook_kind;
            drop(hook);

            let mut closed_hdr =
                EnvelopeHeader::new(EnvelopeKind::HookClosed, session_id.to_string(), now_ms());
            closed_hdr.turn_id = Some(turn_id);
            closed_hdr.exec_id = Some(exec_id);
            closed_hdr.hook_id = Some(hook_id);
            closed_hdr.hook_kind = Some(hook_kind);
            if !self.emit_lifecycle(closed_hdr, Vec::new()).await {
                return false;
            }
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
