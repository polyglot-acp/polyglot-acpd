//! Cross-platform UDS (`AF_UNIX` on Unix and Windows 10/11) and loopback WebSocket server
//! exposing [`AcpdEngine`] over Polyglot Node/Hub Protocol v1.

use std::collections::{HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use acpd_core::engine::AcpdEngine;
use acpd_core::hub::Envelope;
use acpd_core::now_rfc3339;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch, Semaphore};

use crate::catalog_bridge::{DaemonCatalogBridge, InboundDisposition, RoutedFrames};
use crate::file_stream::{
    derive_hub_http_base_url, handle_file_stream_pull, resolve_hub_http_upload_target,
    HubHttpUploadTarget,
};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::header::{HeaderValue, AUTHORIZATION};
use tokio_tungstenite::tungstenite::http::StatusCode;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::WebSocketStream;
use tracing::{debug, info, warn};

/// Default outbound wire frame byte ceiling (12 MiB UTF-8), strictly below the
/// Hub's 16 MiB `defaultMaxMessageSize` (`polyglot-server/internal/hub/conn.go:28`).
pub const DEFAULT_MAX_OUTBOUND_FRAME_BYTES: usize = 12 * 1024 * 1024;
/// Minimum duration an outbound Hub connection must remain stably open alongside
/// real non-auto-resubscribe business progress before refilling reconnect backoff
/// (aligned with `polyglot_core`'s `defaultReconnectBackoffResetDelay`).
pub const DEFAULT_BACKOFF_RESET_STABLE_WINDOW: Duration = Duration::from_secs(60);
const WS_CLOSE_MESSAGE_TOO_BIG: u16 = 1009;
const MAX_PENDING_BUSINESS_IDS: usize = 256;
const MAX_CONCURRENT_FILE_STREAM_PULLS: usize = 8;

#[derive(Debug, Default)]
struct WsBridgeProgress {
    pending_business_ids: Mutex<HashSet<String>>,
    had_business_progress: AtomicBool,
    close_code: AtomicU16,
    oversize_error: AtomicBool,
}

impl WsBridgeProgress {
    fn record_inbound_business_request(&self, env: &Envelope) {
        if !is_business_inbound_request(&env.message_type) {
            return;
        }
        let key = env
            .correlation_id
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(env.id.as_str())
            .trim();
        if key.is_empty() {
            return;
        }
        if let Ok(mut guard) = self.pending_business_ids.lock() {
            if guard.len() >= MAX_PENDING_BUSINESS_IDS {
                guard.clear();
            }
            guard.insert(key.to_string());
        }
    }

    fn observe_outbound_sent(&self, env: &Envelope) {
        if env.message_type == "error" {
            return;
        }
        if env.message_type == "ack"
            && env.payload.get("ok").and_then(|v| v.as_bool()) == Some(false)
        {
            return;
        }
        if let Some(corr) = env.correlation_id.as_deref().map(str::trim) {
            if !corr.is_empty() {
                let matched = self
                    .pending_business_ids
                    .lock()
                    .ok()
                    .is_some_and(|mut guard| guard.remove(corr));
                if matched {
                    self.had_business_progress.store(true, Ordering::Release);
                    return;
                }
            }
        }
        // Only explicit live session/approval stream events count without a correlated
        // business request; session.snapshot, subscribe acks, and unknown types default false.
        if matches!(
            env.message_type.as_str(),
            "session.delta"
                | "approval.request"
                | "approval.requested"
                | "orchestration.child_completed"
        ) {
            self.had_business_progress.store(true, Ordering::Release);
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct WsBridgeOutcome {
    close_code: Option<u16>,
    oversize_error: bool,
    had_business_progress: bool,
}

/// Positive allowlist of inbound client/Hub business requests whose replies count
/// as business progress. Auto-resubscribe (`session.subscribe`), control-plane
/// lifecycle frames, and all unknown types return `false`.
fn is_business_inbound_request(message_type: &str) -> bool {
    matches!(
        message_type,
        "session.create"
            | "session.update"
            | "session.search"
            | "session.config.set"
            | "session.switch_provider"
            | "session.compact"
            | "session.background_task.cancel"
            | "session.entries.page"
            | "session.entry.detail.get"
            | "session.diffs.read"
            | "session.shell"
            | "shell.highlight"
            | "shell.complete"
            | "session.prompt"
            | "prompt.send"
            | "prompt.queue.control"
            | "approval.decide"
            | "approval.decision"
            | "node.sessions.list"
            | "node.skills.list"
            | "node.file.read"
            | "node.file.write"
            | "session.dispatch"
            | "orchestration.send_to_session"
            | "session.mainline.reset"
            | "session.mainline.undo_reset"
            | "session.branch.broadcast"
            | "session.branch.fork"
            | "session.branch.send"
            | "session.branch.land"
            | "session.branch.land_batch"
            | "session.branch.cancel"
            | "session.branch.prune"
            | "session.branch.restore"
            | "session.branch.update"
            | "session.branch.peek"
            | "session.branch.dispose"
    )
}

/// Runs the Hub Protocol v1 session bridge for one connected peer over arbitrary framed channels.
pub async fn serve_hub_peer(
    engine: AcpdEngine,
    inbound_rx: mpsc::Receiver<Envelope>,
    outbound_tx: mpsc::Sender<String>,
    heartbeat_interval: Duration,
    shutdown_rx: watch::Receiver<bool>,
) {
    serve_hub_peer_with_node_id(
        engine,
        inbound_rx,
        outbound_tx,
        heartbeat_interval,
        shutdown_rx,
        None,
    )
    .await;
}

/// Outbound data-plane frame carrying per-session ordering metadata so a queued
/// `session.snapshot` for session `S` is always written before any subsequent `session.delta`
/// for session `S`, without blocking Ping/Pong, urgent control/approval frames, or other sessions.
#[derive(Debug, Clone)]
pub(crate) enum OutboundDataFrame {
    SessionSnapshot { session_id: String, payload: String },
    SessionDelta { session_id: String, payload: String },
    Page { payload: String },
}

#[derive(Debug)]
enum QueuedPage {
    Snapshot {
        session_id: String,
        payload: String,
        trailing_deltas: VecDeque<String>,
    },
    Other {
        payload: String,
    },
}

/// Hard upper bound on frames buffered inside [`OutboundFrameScheduler`] so draining `data_rx`
/// never bypasses the `mpsc::channel(256)` backpressure ceiling under slow-consumer conditions.
const MAX_SCHEDULER_BUFFERED_FRAMES: usize = 256;

/// Deterministic per-session outbound frame scheduler (`ADR 0007 §4.4`):
/// - Same-session deltas arriving after a queued `session.snapshot` attach to that snapshot's
///   barrier and are released strictly after the snapshot is popped (and before any later
///   snapshot for the same session).
/// - Deltas for other sessions with no queued snapshot proceed immediately without head-of-line
///   blocking.
#[derive(Debug, Default)]
pub(crate) struct OutboundFrameScheduler {
    ready_deltas: VecDeque<String>,
    pages: VecDeque<QueuedPage>,
    total_buffered: usize,
}

impl OutboundFrameScheduler {
    pub(crate) fn is_empty(&self) -> bool {
        self.total_buffered == 0
    }

    pub(crate) fn len(&self) -> usize {
        self.total_buffered
    }

    pub(crate) fn push(&mut self, frame: OutboundDataFrame) {
        self.total_buffered = self.total_buffered.saturating_add(1);
        match frame {
            OutboundDataFrame::SessionSnapshot {
                session_id,
                payload,
            } => {
                self.pages.push_back(QueuedPage::Snapshot {
                    session_id,
                    payload,
                    trailing_deltas: VecDeque::new(),
                });
            }
            OutboundDataFrame::Page { payload } => {
                self.pages.push_back(QueuedPage::Other { payload });
            }
            OutboundDataFrame::SessionDelta {
                session_id,
                payload,
            } => {
                if let Some(QueuedPage::Snapshot {
                    trailing_deltas, ..
                }) = self.pages.iter_mut().rev().find(|p| {
                    matches!(p, QueuedPage::Snapshot { session_id: sid, .. } if sid == &session_id)
                }) {
                    trailing_deltas.push_back(payload);
                } else {
                    self.ready_deltas.push_back(payload);
                }
            }
        }
    }

    pub(crate) fn pop_next(&mut self) -> Option<String> {
        if let Some(delta) = self.ready_deltas.pop_front() {
            self.total_buffered = self.total_buffered.saturating_sub(1);
            return Some(delta);
        }
        match self.pages.pop_front()? {
            QueuedPage::Snapshot {
                payload,
                trailing_deltas,
                ..
            } => {
                self.total_buffered = self.total_buffered.saturating_sub(1);
                self.ready_deltas.extend(trailing_deltas);
                Some(payload)
            }
            QueuedPage::Other { payload } => {
                self.total_buffered = self.total_buffered.saturating_sub(1);
                Some(payload)
            }
        }
    }
}

/// Runs the Hub Protocol v1 session bridge for one connected peer, optionally overriding the
/// announced `nodeId` on outbound envelopes (used by managed runtimes such as AWS Bedrock
/// AgentCore Runtime where each session binds dynamically via request headers).
pub async fn serve_hub_peer_with_node_id(
    engine: AcpdEngine,
    inbound_rx: mpsc::Receiver<Envelope>,
    outbound_tx: mpsc::Sender<String>,
    heartbeat_interval: Duration,
    shutdown_rx: watch::Receiver<bool>,
    node_id_override: Option<String>,
) {
    let effective_node_id = node_id_override
        .as_deref()
        .unwrap_or_else(|| engine.node_id())
        .to_string();
    let http_target = resolve_hub_http_upload_target(None, None, effective_node_id);
    let (data_tx, mut data_rx) = mpsc::channel::<OutboundDataFrame>(256);
    let forward_tx = outbound_tx.clone();
    let forward_task = tokio::spawn(async move {
        let mut scheduler = OutboundFrameScheduler::default();
        loop {
            if scheduler.is_empty() {
                match data_rx.recv().await {
                    Some(frame) => scheduler.push(frame),
                    None => break,
                }
            }
            while scheduler.len() < MAX_SCHEDULER_BUFFERED_FRAMES {
                match data_rx.try_recv() {
                    Ok(frame) => scheduler.push(frame),
                    Err(_) => break,
                }
            }
            if let Some(payload) = scheduler.pop_next() {
                if forward_tx.send(payload).await.is_err() {
                    break;
                }
            }
        }
    });
    serve_hub_peer_internal(
        engine,
        inbound_rx,
        outbound_tx,
        data_tx,
        heartbeat_interval,
        shutdown_rx,
        node_id_override,
        None,
        http_target,
    )
    .await;
    let _ = forward_task.await;
}

// Legacy complexity (31/25); split during follow-up refactor.
#[allow(clippy::too_many_arguments, clippy::cognitive_complexity)]
async fn serve_hub_peer_internal(
    engine: AcpdEngine,
    mut inbound_rx: mpsc::Receiver<Envelope>,
    control_tx: mpsc::Sender<String>,
    data_tx: mpsc::Sender<OutboundDataFrame>,
    heartbeat_interval: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
    node_id_override: Option<String>,
    progress: Option<Arc<WsBridgeProgress>>,
    hub_http_target: Option<HubHttpUploadTarget>,
) {
    let mut engine_events = engine.subscribe_events();
    let override_ref = node_id_override.as_deref();
    let effective_node_id = override_ref.unwrap_or_else(|| engine.node_id()).to_string();
    let mut catalog_bridge = DaemonCatalogBridge::new();
    let file_stream_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_FILE_STREAM_PULLS));

    // Immediately announce node.register and initial node.inventory on connect.
    let reg = apply_node_id_override(&engine.build_node_register_envelope().await, override_ref);
    if send_envelope(&control_tx, &reg).await.is_err() {
        return;
    }
    let inv = apply_node_id_override(&engine.build_node_inventory_envelope().await, override_ref);
    if send_envelope(&control_tx, &inv).await.is_err() {
        return;
    }

    let mut heartbeat = tokio::time::interval(heartbeat_interval.max(Duration::from_secs(1)));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Skip immediate first tick since we just registered.
    heartbeat.tick().await;

    loop {
        let next_throttle_deadline = catalog_bridge.next_throttle_deadline();
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = async {
                if let Some(deadline) = next_throttle_deadline {
                    tokio::time::sleep_until(deadline).await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                let flushed = catalog_bridge
                    .flush_due_throttled(&engine, tokio::time::Instant::now())
                    .await;
                if emit_routed_frames(
                    RoutedFrames {
                        control_frames: Vec::new(),
                        delta_frames: flushed,
                        page_frames: Vec::new(),
                    },
                    override_ref,
                    &control_tx,
                    &data_tx,
                    progress.as_ref(),
                )
                .await
                .is_err()
                {
                    break;
                }
            }
            maybe_in = inbound_rx.recv() => {
                match maybe_in {
                    Some(mut env) => {
                        normalize_inbound_for_node_id_override(
                            &mut env,
                            override_ref,
                            engine.node_id(),
                        );
                        match catalog_bridge
                            .handle_inbound(&engine, env, &effective_node_id)
                            .await
                        {
                            InboundDisposition::Handled(routed) => {
                                if emit_routed_frames(
                                    routed,
                                    override_ref,
                                    &control_tx,
                                    &data_tx,
                                    progress.as_ref(),
                                )
                                .await
                                .is_err()
                                {
                                    break;
                                }
                            }
                            InboundDisposition::FileStreamPull(req) => {
                                let sem = Arc::clone(&file_stream_sem);
                                let eng = engine.clone();
                                let target = hub_http_target.clone();
                                let tx = control_tx.clone();
                                tokio::spawn(async move {
                                    let Ok(_permit) = sem.acquire_owned().await else {
                                        return;
                                    };
                                    handle_file_stream_pull(eng, target, req, tx).await;
                                });
                            }
                            InboundDisposition::ForwardToEngine(env) => {
                                let eng = engine.clone();
                                tokio::spawn(async move {
                                    eng.handle_envelope(env).await;
                                });
                            }
                        }
                    }
                    None => break,
                }
            }
            event = engine_events.recv() => {
                match event {
                    Ok(env) => {
                        let routed = catalog_bridge
                            .translate_outbound(
                                &engine,
                                env,
                                &effective_node_id,
                                tokio::time::Instant::now(),
                            )
                            .await;
                        if emit_routed_frames(
                            routed,
                            override_ref,
                            &control_tx,
                            &data_tx,
                            progress.as_ref(),
                        )
                        .await
                        .is_err()
                        {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                        warn!(skipped, "UDS/WS peer lagged behind engine events");
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
            _ = heartbeat.tick() => {
                let hb = apply_node_id_override(
                    &engine.build_node_heartbeat_envelope().await,
                    override_ref,
                );
                if send_envelope(&control_tx, &hb).await.is_err() {
                    break;
                }
            }
        }
    }
}

fn outbound_frame_limit_bytes(message_type: &str) -> usize {
    match message_type {
        "session.snapshot"
        | "session.entries.page.result"
        | "session.entry.detail.result"
        | "session.delta"
        | "approval.requested"
        | "session.branch.peek.result" => acpd_core::hub::MAX_WIRE_PAGE_BYTES,
        _ => DEFAULT_MAX_OUTBOUND_FRAME_BYTES,
    }
}

async fn emit_routed_frames(
    routed: RoutedFrames,
    override_ref: Option<&str>,
    control_tx: &mpsc::Sender<String>,
    data_tx: &mpsc::Sender<OutboundDataFrame>,
    progress: Option<&Arc<WsBridgeProgress>>,
) -> Result<(), ()> {
    for env in routed.control_frames {
        let out_env = apply_node_id_override(&env, override_ref);
        let limit = outbound_frame_limit_bytes(&out_env.message_type);
        match send_envelope_bounded(control_tx, &out_env, limit).await {
            Ok(true) => {
                if let Some(tracker) = progress {
                    tracker.observe_outbound_sent(&out_env);
                }
            }
            Ok(false) => {}
            Err(()) => return Err(()),
        }
    }
    for env in routed.page_frames {
        let out_env = apply_node_id_override(&env, override_ref);
        let limit = outbound_frame_limit_bytes(&out_env.message_type);
        match send_data_envelope_bounded(control_tx, data_tx, &out_env, limit, false).await {
            Ok(true) => {
                if let Some(tracker) = progress {
                    tracker.observe_outbound_sent(&out_env);
                }
            }
            Ok(false) => {}
            Err(()) => return Err(()),
        }
    }
    for env in routed.delta_frames {
        let out_env = apply_node_id_override(&env, override_ref);
        let limit = outbound_frame_limit_bytes(&out_env.message_type);
        match send_data_envelope_bounded(control_tx, data_tx, &out_env, limit, true).await {
            Ok(true) => {
                if let Some(tracker) = progress {
                    tracker.observe_outbound_sent(&out_env);
                }
            }
            Ok(false) => {}
            Err(()) => return Err(()),
        }
    }
    Ok(())
}

async fn send_data_envelope_bounded(
    error_tx: &mpsc::Sender<String>,
    data_tx: &mpsc::Sender<OutboundDataFrame>,
    env: &Envelope,
    max_frame_bytes: usize,
    is_delta: bool,
) -> Result<bool, ()> {
    let encoded = serde_json::to_string(env).map_err(|_| ())?;
    if encoded.len() > max_frame_bytes {
        let session_id = extract_envelope_session_id(env);
        warn!(
            message_type = %env.message_type,
            session_id = ?session_id,
            bytes = encoded.len(),
            max_bytes = max_frame_bytes,
            "Blocked oversized outbound Hub envelope"
        );
        if env.correlation_id.is_some()
            || matches!(
                env.message_type.as_str(),
                "session.snapshot" | "session.entries.page.result" | "session.entry.detail.result"
            )
        {
            let mut err_env = Envelope::new(
                format!("err-{}", env.id),
                "error",
                now_rfc3339(),
                serde_json::json!({
                    "code": "payload_too_large",
                    "message": format!(
                        "Outbound {} frame ({} UTF-8 bytes) exceeds maximum allowed size ({} bytes)",
                        env.message_type,
                        encoded.len(),
                        max_frame_bytes
                    ),
                    "sessionId": session_id,
                    "bytes": encoded.len(),
                    "maxBytes": max_frame_bytes,
                }),
            );
            err_env.correlation_id = env.correlation_id.clone();
            err_env.node_id = env.node_id.clone();
            if let Ok(err_encoded) = serde_json::to_string(&err_env) {
                if err_encoded.len() <= max_frame_bytes {
                    error_tx.send(err_encoded).await.map_err(|_| ())?;
                }
            }
        }
        return Ok(false);
    }
    let item = if is_delta {
        OutboundDataFrame::SessionDelta {
            session_id: extract_envelope_session_id(env)
                .unwrap_or_default()
                .to_string(),
            payload: encoded,
        }
    } else if env.message_type == "session.snapshot" {
        OutboundDataFrame::SessionSnapshot {
            session_id: extract_envelope_session_id(env)
                .unwrap_or_default()
                .to_string(),
            payload: encoded,
        }
    } else {
        OutboundDataFrame::Page { payload: encoded }
    };
    data_tx.send(item).await.map_err(|_| ())?;
    Ok(true)
}

fn extract_envelope_session_id(env: &Envelope) -> Option<&str> {
    env.payload
        .get("sessionId")
        .and_then(|v| v.as_str())
        .or_else(|| {
            env.payload
                .get("header")
                .and_then(|h| h.get("id"))
                .and_then(|v| v.as_str())
        })
}

fn normalize_inbound_for_node_id_override(
    env: &mut Envelope,
    node_id_override: Option<&str>,
    engine_node_id: &str,
) {
    let Some(override_id) = node_id_override else {
        return;
    };
    let field = match env.message_type.as_str() {
        "orchestration.child_completed" | "session.create" | "session.hydrate" => "parentNodeId",
        "orchestration.send_to_session" | "session.dispatch" => "callerNodeId",
        "prompt.send" | "session.prompt" => "sourceNodeId",
        _ => return,
    };
    if let Some(obj) = env.payload.as_object_mut() {
        if obj.get(field).and_then(|v| v.as_str()).map(str::trim) == Some(override_id) {
            obj.insert(
                field.to_string(),
                serde_json::Value::String(engine_node_id.to_string()),
            );
        }
    }
}

fn apply_node_id_override(env: &Envelope, node_id_override: Option<&str>) -> Envelope {
    let Some(override_id) = node_id_override else {
        return env.clone();
    };
    let orig_node_id = env.node_id.as_deref();
    let mut cloned = env.clone();
    if cloned.node_id.is_some() {
        cloned.node_id = Some(override_id.to_string());
    }
    if let Some(obj) = cloned.payload.as_object_mut() {
        if obj.contains_key("nodeId") {
            obj.insert(
                "nodeId".to_string(),
                serde_json::Value::String(override_id.to_string()),
            );
        }
        if cloned.message_type == "orchestration.child_completed" {
            if obj.contains_key("sourceNodeId") {
                obj.insert(
                    "sourceNodeId".to_string(),
                    serde_json::Value::String(override_id.to_string()),
                );
            }
            if let Some(orig) = orig_node_id {
                if obj.get("parentNodeId").and_then(|v| v.as_str()) == Some(orig) {
                    obj.insert(
                        "parentNodeId".to_string(),
                        serde_json::Value::String(override_id.to_string()),
                    );
                }
            }
        } else if let Some(orig) = orig_node_id {
            match cloned.message_type.as_str() {
                "session.delta" => {
                    if let Some(ops) = obj.get_mut("ops").and_then(|v| v.as_array_mut()) {
                        for op in ops {
                            if let Some(entry) = op.get_mut("entry") {
                                rewrite_child_completion_source_node_id(entry, orig, override_id);
                            }
                        }
                    }
                }
                "session.snapshot" => {
                    if let Some(entries) = obj.get_mut("entries").and_then(|v| v.as_array_mut()) {
                        for entry in entries {
                            rewrite_child_completion_source_node_id(entry, orig, override_id);
                        }
                    }
                }
                "session.branch.peek.result" => {
                    for field in ["mainlineDelta", "peerEntries"] {
                        if let Some(entries) = obj.get_mut(field).and_then(|v| v.as_array_mut()) {
                            for entry in entries {
                                rewrite_child_completion_source_node_id(entry, orig, override_id);
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }
    cloned
}

fn rewrite_child_completion_source_node_id(
    entry: &mut serde_json::Value,
    orig_node_id: &str,
    override_id: &str,
) {
    let Some(obj) = entry.as_object_mut() else {
        return;
    };
    if obj.get("type").and_then(|v| v.as_str()) == Some("child_completion")
        && obj.get("sourceNodeId").and_then(|v| v.as_str()) == Some(orig_node_id)
    {
        obj.insert(
            "sourceNodeId".to_string(),
            serde_json::Value::String(override_id.to_string()),
        );
    }
}

async fn send_envelope(tx: &mpsc::Sender<String>, env: &Envelope) -> Result<(), ()> {
    send_envelope_bounded(tx, env, DEFAULT_MAX_OUTBOUND_FRAME_BYTES)
        .await
        .map(|_| ())
}

/// Serializes and sends an outbound envelope only if its UTF-8 byte length is
/// within `max_frame_bytes`. Returns `Ok(true)` if the original envelope was
/// sent, `Ok(false)` if it was blocked as oversized (with a compact `error`
/// envelope emitted for correlated or snapshot responses), or `Err(())` if the
/// channel closed.
async fn send_envelope_bounded(
    tx: &mpsc::Sender<String>,
    env: &Envelope,
    max_frame_bytes: usize,
) -> Result<bool, ()> {
    let encoded = serde_json::to_string(env).map_err(|_| ())?;
    if encoded.len() > max_frame_bytes {
        let session_id = env
            .payload
            .get("sessionId")
            .and_then(|v| v.as_str())
            .or_else(|| {
                env.payload
                    .get("header")
                    .and_then(|h| h.get("id"))
                    .and_then(|v| v.as_str())
            });
        warn!(
            message_type = %env.message_type,
            session_id = ?session_id,
            bytes = encoded.len(),
            max_bytes = max_frame_bytes,
            "Blocked oversized outbound Hub envelope"
        );
        if env.correlation_id.is_some()
            || matches!(
                env.message_type.as_str(),
                "session.snapshot" | "session.entries.page.result" | "session.entry.detail.result"
            )
        {
            let mut err_env = Envelope::new(
                format!("err-{}", env.id),
                "error",
                now_rfc3339(),
                serde_json::json!({
                    "code": "payload_too_large",
                    "message": format!(
                        "Outbound {} frame ({} UTF-8 bytes) exceeds maximum allowed size ({} bytes)",
                        env.message_type,
                        encoded.len(),
                        max_frame_bytes
                    ),
                    "sessionId": session_id,
                    "bytes": encoded.len(),
                    "maxBytes": max_frame_bytes,
                }),
            );
            err_env.correlation_id = env.correlation_id.clone();
            err_env.node_id = env.node_id.clone();
            if let Ok(err_encoded) = serde_json::to_string(&err_env) {
                if err_encoded.len() <= max_frame_bytes {
                    tx.send(err_encoded).await.map_err(|_| ())?;
                }
            }
        }
        return Ok(false);
    }
    tx.send(encoded).await.map_err(|_| ())?;
    Ok(true)
}

fn extract_query_param(query: Option<&str>, key: &str) -> Option<String> {
    let query = query?;
    for pair in query.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        if k == key {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

fn sanitize_node_id(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 256 {
        return None;
    }
    if trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
    {
        Some(trimmed.to_string())
    } else {
        None
    }
}

fn extract_ws_node_id_override(req: &Request) -> Option<String> {
    let query = req.uri().query();
    if let Some(val) = extract_query_param(query, "nodeId").and_then(|v| sanitize_node_id(&v)) {
        return Some(val);
    }
    if let Some(val) = req
        .headers()
        .get("x-amzn-bedrock-agentcore-runtime-session-id")
        .and_then(|v| v.to_str().ok())
        .and_then(sanitize_node_id)
    {
        return Some(val);
    }
    extract_query_param(query, "runtimeSessionId").and_then(|v| sanitize_node_id(&v))
}

async fn try_handle_http_ping(stream: &mut TcpStream) -> std::io::Result<bool> {
    let mut peek_buf = [0u8; 256];
    let n = match tokio::time::timeout(Duration::from_secs(5), stream.peek(&mut peek_buf)).await {
        Ok(Ok(n)) => n,
        Ok(Err(err)) => return Err(err),
        Err(_) => return Ok(false),
    };
    if n == 0 {
        return Ok(false);
    }
    let head = String::from_utf8_lossy(&peek_buf[..n]);
    let first_line = head.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let path = target.split('?').next().unwrap_or("");

    if !matches!(method, "GET" | "HEAD") || path != "/ping" {
        return Ok(false);
    }

    // Drain request headers cleanly before sending the HTTP response.
    let mut drain_buf = [0u8; 4096];
    let mut total_read = 0usize;
    let mut seen = Vec::with_capacity(512);
    while total_read < 8192 {
        match tokio::time::timeout(Duration::from_secs(2), stream.read(&mut drain_buf)).await {
            Ok(Ok(0)) => break,
            Ok(Ok(read_n)) => {
                total_read += read_n;
                seen.extend_from_slice(&drain_buf[..read_n]);
                if seen.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            _ => break,
        }
    }

    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let body = format!(r#"{{"status":"Healthy","time_of_last_update":{now_secs}}}"#);
    let response = if method == "HEAD" {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
    } else {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )
    };
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await?;
    let _ = stream.shutdown().await;
    Ok(true)
}

/// Bridges a split `tokio-tungstenite` WebSocket stream to [`serve_hub_peer_with_node_id`].
///
/// `tungstenite` automatically queues an RFC 6455 `Pong` frame in its internal write buffer when
/// `ws_read` receives `Message::Ping`, but on a split stream that buffer only flushes when
/// `ws_sink` is polled. Forwarding a lightweight flush signal wakes `writer_task` immediately so
/// idle connections answer keepalive pings without emitting duplicate `Pong` frames.
async fn run_ws_hub_bridge<S>(
    ws_stream: WebSocketStream<S>,
    engine: AcpdEngine,
    heartbeat_interval: Duration,
    shutdown_rx: watch::Receiver<bool>,
    node_id_override: Option<String>,
    hub_http_target: Option<HubHttpUploadTarget>,
    direction_label: &'static str,
) -> WsBridgeOutcome
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut ws_sink, mut ws_read) = ws_stream.split();
    let (in_tx, in_rx) = mpsc::channel::<Envelope>(256);
    let (control_tx, mut control_rx) = mpsc::channel::<String>(256);
    let (data_tx, mut data_rx) = mpsc::channel::<OutboundDataFrame>(256);
    let (flush_tx, mut flush_rx) = mpsc::channel::<()>(32);
    let progress = Arc::new(WsBridgeProgress::default());
    let reader_progress = Arc::clone(&progress);
    let writer_progress = Arc::clone(&progress);

    let reader_task = tokio::spawn(async move {
        while let Some(msg_res) = ws_read.next().await {
            match msg_res {
                Ok(Message::Text(text)) => match serde_json::from_str::<Envelope>(&text) {
                    Ok(env) => {
                        reader_progress.record_inbound_business_request(&env);
                        if in_tx.send(env).await.is_err() {
                            break;
                        }
                    }
                    Err(err) => {
                        warn!(error = %err, direction = direction_label, "Invalid Hub envelope on WS");
                    }
                },
                Ok(Message::Ping(_)) => {
                    // tungstenite already queued the Pong reply; wake writer_task to flush ws_sink.
                    let _ = flush_tx.try_send(());
                }
                Ok(Message::Close(frame)) => {
                    if let Some(cf) = frame {
                        let code: u16 = cf.code.into();
                        reader_progress.close_code.store(code, Ordering::Release);
                        if cf.code == CloseCode::Size || code == WS_CLOSE_MESSAGE_TOO_BIG {
                            reader_progress
                                .oversize_error
                                .store(true, Ordering::Release);
                        }
                    }
                    break;
                }
                Ok(_) => {}
                Err(err) => {
                    if matches!(err, WsError::Capacity(_)) {
                        reader_progress
                            .oversize_error
                            .store(true, Ordering::Release);
                    }
                    debug!(error = %err, direction = direction_label, "WS read ended");
                    break;
                }
            }
        }
    });

    // Strict 3-lane biased writer (`ADR 0007 §2.4, §4.4`):
    // 1. RFC 6455 Pong flush (highest)
    // 2. Urgent control frames (heartbeat, register, ack, error, approval.*)
    // 3. Per-session ordered data scheduler (snapshot strictly precedes subsequent same-session
    //    deltas while unblocked deltas from other sessions proceed without head-of-line blocking)
    let writer_task = tokio::spawn(async move {
        let mut scheduler = OutboundFrameScheduler::default();
        let mut control_closed = false;
        let mut data_closed = false;

        loop {
            if scheduler.is_empty() {
                tokio::select! {
                    biased;
                    maybe_flush = flush_rx.recv() => {
                        match maybe_flush {
                            Some(()) => {
                                if let Err(err) = ws_sink.flush().await {
                                    if matches!(err, WsError::Capacity(_)) {
                                        writer_progress.oversize_error.store(true, Ordering::Release);
                                    }
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                    maybe_ctrl = control_rx.recv(), if !control_closed => {
                        match maybe_ctrl {
                            Some(payload) => {
                                if let Err(err) = ws_sink.send(Message::Text(payload)).await {
                                    if matches!(err, WsError::Capacity(_)) {
                                        writer_progress.oversize_error.store(true, Ordering::Release);
                                    }
                                    break;
                                }
                            }
                            None => control_closed = true,
                        }
                    }
                    maybe_data = data_rx.recv(), if !data_closed => {
                        match maybe_data {
                            Some(frame) => scheduler.push(frame),
                            None => data_closed = true,
                        }
                    }
                    else => break,
                }
                if scheduler.is_empty() {
                    if control_closed && data_closed {
                        break;
                    }
                    continue;
                }
            }

            // Always give Pong flushes and urgent control frames immediate priority between writes.
            if let Ok(()) = flush_rx.try_recv() {
                if let Err(err) = ws_sink.flush().await {
                    if matches!(err, WsError::Capacity(_)) {
                        writer_progress
                            .oversize_error
                            .store(true, Ordering::Release);
                    }
                    break;
                }
                continue;
            }
            if !control_closed {
                match control_rx.try_recv() {
                    Ok(payload) => {
                        if let Err(err) = ws_sink.send(Message::Text(payload)).await {
                            if matches!(err, WsError::Capacity(_)) {
                                writer_progress
                                    .oversize_error
                                    .store(true, Ordering::Release);
                            }
                            break;
                        }
                        continue;
                    }
                    Err(mpsc::error::TryRecvError::Disconnected) => control_closed = true,
                    Err(mpsc::error::TryRecvError::Empty) => {}
                }
            }

            // Drain queued data frames up to the bounded scheduler cap so per-session snapshot
            // barriers see pending items while preserving mpsc::channel backpressure.
            if !data_closed {
                while scheduler.len() < MAX_SCHEDULER_BUFFERED_FRAMES {
                    match data_rx.try_recv() {
                        Ok(frame) => scheduler.push(frame),
                        Err(mpsc::error::TryRecvError::Empty) => break,
                        Err(mpsc::error::TryRecvError::Disconnected) => {
                            data_closed = true;
                            break;
                        }
                    }
                }
            }

            if let Some(payload) = scheduler.pop_next() {
                if let Err(err) = ws_sink.send(Message::Text(payload)).await {
                    if matches!(err, WsError::Capacity(_)) {
                        writer_progress
                            .oversize_error
                            .store(true, Ordering::Release);
                    }
                    break;
                }
            }
        }
        let _ = ws_sink.close().await;
    });

    serve_hub_peer_internal(
        engine,
        in_rx,
        control_tx,
        data_tx,
        heartbeat_interval,
        shutdown_rx,
        node_id_override,
        Some(Arc::clone(&progress)),
        hub_http_target,
    )
    .await;
    reader_task.abort();
    writer_task.abort();

    let raw_code = progress.close_code.load(Ordering::Acquire);
    let close_code = (raw_code != 0).then_some(raw_code);
    let oversize_error = progress.oversize_error.load(Ordering::Acquire)
        || close_code == Some(WS_CLOSE_MESSAGE_TOO_BIG);
    let had_business_progress =
        !oversize_error && progress.had_business_progress.load(Ordering::Acquire);

    WsBridgeOutcome {
        close_code,
        oversize_error,
        had_business_progress,
    }
}

/// Runs a WebSocket listener speaking Hub Protocol v1 JSON envelopes on `/`, `/ws`, and `/v1/ws`,
/// while also serving `GET /ping` JSON health checks for managed container runtimes (such as AWS
/// Bedrock AgentCore Runtime).
pub async fn serve_ws(
    listener: TcpListener,
    engine: AcpdEngine,
    heartbeat_interval: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<()> {
    info!(addr = %listener.local_addr()?, "Listening on HTTP/WebSocket (Node/Hub Protocol v1 + /ping)");
    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    info!("Shutting down polyglot-acpd WebSocket listener");
                    break;
                }
            }
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((mut stream, peer_addr)) => {
                        let eng = engine.clone();
                        let peer_shutdown = shutdown_rx.clone();
                        tokio::spawn(async move {
                            match try_handle_http_ping(&mut stream).await {
                                Ok(true) => {
                                    debug!(peer = %peer_addr, "Served HTTP /ping health check");
                                    return;
                                }
                                Ok(false) => {}
                                Err(err) => {
                                    debug!(peer = %peer_addr, error = %err, "Failed peeking incoming HTTP connection");
                                    return;
                                }
                            }

                            info!(peer = %peer_addr, "Accepted WebSocket connection");
                            let captured_node_id: Arc<Mutex<Option<String>>> =
                                Arc::new(Mutex::new(None));
                            let capture_slot = Arc::clone(&captured_node_id);

                            let handshake = tokio_tungstenite::accept_hdr_async(
                                stream,
                                move |req: &Request, resp: Response| -> Result<Response, ErrorResponse> {
                                    let path = req.uri().path();
                                    if !matches!(path, "/" | "/ws" | "/v1/ws") {
                                        let mut err_resp = ErrorResponse::new(Some(
                                            "Not Found".to_string(),
                                        ));
                                        *err_resp.status_mut() = StatusCode::NOT_FOUND;
                                        return Err(err_resp);
                                    }
                                    if let Some(nid) = extract_ws_node_id_override(req) {
                                        if let Ok(mut guard) = capture_slot.lock() {
                                            *guard = Some(nid);
                                        }
                                    }
                                    Ok(resp)
                                },
                            )
                            .await;

                            match handshake {
                                Ok(ws_stream) => {
                                    let node_id_override = captured_node_id
                                        .lock()
                                        .ok()
                                        .and_then(|g| g.clone());
                                    let effective_node_id = node_id_override
                                        .clone()
                                        .unwrap_or_else(|| eng.node_id().to_string());
                                    let http_target = resolve_hub_http_upload_target(
                                        None,
                                        None,
                                        effective_node_id,
                                    );
                                    run_ws_hub_bridge(
                                        ws_stream,
                                        eng,
                                        heartbeat_interval,
                                        peer_shutdown,
                                        node_id_override,
                                        http_target,
                                        "inbound",
                                    )
                                    .await;
                                }
                                Err(err) => warn!(peer = %peer_addr, error = %err, "WS handshake failed"),
                            }
                        });
                    }
                    Err(err) => warn!(error = %err, "TCP accept failed"),
                }
            }
        }
    }
    Ok(())
}

/// Connects outbound to a remote `polyglot-server` Hub WebSocket endpoint (`/v1/ws`) using an
/// optional Bearer token (`pgw_*` ephemeral worker token or `pgt_*` headless node device token).
/// Automatically reconnects with exponential backoff on transient drops and exits cleanly on
/// shutdown or HTTP 401/403 rejection (e.g. revoked or expired ephemeral worker token).
pub async fn connect_outbound_ws(
    hub_ws_url: String,
    bearer_token: Option<String>,
    engine: AcpdEngine,
    heartbeat_interval: Duration,
    max_backoff: Duration,
    shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<()> {
    connect_outbound_ws_with_stable_window(
        hub_ws_url,
        bearer_token,
        engine,
        heartbeat_interval,
        max_backoff,
        DEFAULT_BACKOFF_RESET_STABLE_WINDOW,
        shutdown_rx,
    )
    .await
}

async fn connect_outbound_ws_with_stable_window(
    hub_ws_url: String,
    bearer_token: Option<String>,
    engine: AcpdEngine,
    heartbeat_interval: Duration,
    max_backoff: Duration,
    stable_window: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let initial_backoff = Duration::from_millis(500);
    let cap_backoff = max_backoff.max(initial_backoff);
    let mut backoff = initial_backoff;

    info!(
        url = %hub_ws_url,
        has_token = bearer_token.as_deref().is_some_and(|t| !t.trim().is_empty()),
        "Starting outbound worker WebSocket loop (Node/Hub Protocol v1)"
    );

    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        let mut req = hub_ws_url.as_str().into_client_request().map_err(|err| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, err.to_string())
        })?;

        if let Some(ref token) = bearer_token {
            let trimmed = token.trim();
            if !trimmed.is_empty() {
                let header_val =
                    HeaderValue::from_str(&format!("Bearer {trimmed}")).map_err(|err| {
                        std::io::Error::new(std::io::ErrorKind::InvalidInput, err.to_string())
                    })?;
                req.headers_mut().insert(AUTHORIZATION, header_val);
            }
        }

        let connect_outcome = tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
            res = tokio_tungstenite::connect_async(req) => res,
        };

        match connect_outcome {
            Ok((ws_stream, _resp)) => {
                info!(url = %hub_ws_url, "Connected outbound worker to Hub WebSocket");
                let connected_at = tokio::time::Instant::now();

                let derived_http = derive_hub_http_base_url(&hub_ws_url);
                let http_target = resolve_hub_http_upload_target(
                    derived_http,
                    bearer_token.clone(),
                    engine.node_id().to_string(),
                );
                let outcome = run_ws_hub_bridge(
                    ws_stream,
                    engine.clone(),
                    heartbeat_interval,
                    shutdown_rx.clone(),
                    None,
                    http_target,
                    "outbound",
                )
                .await;

                if *shutdown_rx.borrow() {
                    break;
                }
                let stable_for = connected_at.elapsed();
                // Long-lived outbound worker reconnects remain unbounded so headless nodes
                // recover after Hub restarts, but backoff only refills when real non-auto-
                // resubscribe business progress occurred AND the connection stayed stably
                // open >= 60s AND did not close with an oversize/1009 error.
                if outcome.had_business_progress
                    && !outcome.oversize_error
                    && stable_for >= stable_window
                {
                    backoff = initial_backoff;
                    warn!(
                        url = %hub_ws_url,
                        close_code = ?outcome.close_code,
                        stable_ms = stable_for.as_millis() as u64,
                        backoff_ms = backoff.as_millis() as u64,
                        "Outbound Hub connection closed after stable business progress; reconnecting"
                    );
                } else {
                    warn!(
                        url = %hub_ws_url,
                        close_code = ?outcome.close_code,
                        oversize_error = outcome.oversize_error,
                        had_business_progress = outcome.had_business_progress,
                        stable_ms = stable_for.as_millis() as u64,
                        backoff_ms = backoff.as_millis() as u64,
                        "Outbound Hub connection closed without stable business progress; backing off"
                    );
                }
            }
            Err(WsError::Http(resp))
                if resp.status().as_u16() == 401 || resp.status().as_u16() == 403 =>
            {
                warn!(
                    url = %hub_ws_url,
                    status = resp.status().as_u16(),
                    "Hub rejected worker authentication (revoked or expired token); exiting cleanly"
                );
                return Ok(());
            }
            Err(err) => {
                warn!(
                    url = %hub_ws_url,
                    error = %err,
                    backoff_ms = backoff.as_millis() as u64,
                    "Outbound Hub WebSocket connect failed; retrying"
                );
            }
        }

        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(cap_backoff);
    }

    info!("Outbound worker WebSocket loop stopped");
    Ok(())
}

/// Cleans up an existing stale socket path and ensures its parent directory exists.
fn prepare_uds_path(path: &Path) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    if path.exists() {
        let _ = std::fs::remove_file(path);
    }
    Ok(())
}

/// Runs a real `AF_UNIX` Unix Domain Socket server exchanging NDJSON Hub Protocol v1 envelopes.
#[cfg(unix)]
pub async fn serve_uds(
    uds_path: PathBuf,
    engine: AcpdEngine,
    heartbeat_interval: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<()> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    prepare_uds_path(&uds_path)?;
    let listener = tokio::net::UnixListener::bind(&uds_path)?;
    info!(path = %uds_path.display(), "Listening on AF_UNIX UDS (NDJSON Node/Hub Protocol v1)");

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    info!(path = %uds_path.display(), "Shutting down polyglot-acpd UDS listener");
                    break;
                }
            }
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, _addr)) => {
                        info!(path = %uds_path.display(), "Accepted AF_UNIX UDS peer");
                        let eng = engine.clone();
                        let peer_shutdown = shutdown_rx.clone();
                        tokio::spawn(async move {
                            let (read_half, mut write_half) = stream.into_split();
                            let (in_tx, in_rx) = mpsc::channel::<Envelope>(256);
                            let (out_tx, mut out_rx) = mpsc::channel::<String>(256);

                            let reader_task = tokio::spawn(async move {
                                let mut reader = BufReader::new(read_half);
                                let mut line = String::new();
                                loop {
                                    line.clear();
                                    match reader.read_line(&mut line).await {
                                        Ok(0) => break,
                                        Ok(_) => {
                                            let trimmed = line.trim();
                                            if trimmed.is_empty() {
                                                continue;
                                            }
                                            match serde_json::from_str::<Envelope>(trimmed) {
                                                Ok(env) => {
                                                    if in_tx.send(env).await.is_err() {
                                                        break;
                                                    }
                                                }
                                                Err(err) => {
                                                    warn!(error = %err, "Invalid NDJSON envelope on UDS");
                                                }
                                            }
                                        }
                                        Err(_) => break,
                                    }
                                }
                            });

                            let writer_task = tokio::spawn(async move {
                                while let Some(mut line) = out_rx.recv().await {
                                    line.push('\n');
                                    if write_half.write_all(line.as_bytes()).await.is_err() {
                                        break;
                                    }
                                    if write_half.flush().await.is_err() {
                                        break;
                                    }
                                }
                                let _ = write_half.shutdown().await;
                            });

                            serve_hub_peer(eng, in_rx, out_tx, heartbeat_interval, peer_shutdown).await;
                            reader_task.abort();
                            writer_task.abort();
                        });
                    }
                    Err(err) => warn!(error = %err, "UDS accept failed"),
                }
            }
        }
    }

    let _ = std::fs::remove_file(&uds_path);
    Ok(())
}

/// Runs a real WinSock2 `AF_UNIX` Unix Domain Socket server on Windows 10/11 exchanging NDJSON
/// Hub Protocol v1 envelopes, wire-compatible with Go `net.Dial("unix", path)` on Windows.
#[cfg(windows)]
pub async fn serve_uds(
    uds_path: PathBuf,
    engine: AcpdEngine,
    heartbeat_interval: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<()> {
    use std::io::{BufRead, BufReader, Write};
    use std::net::Shutdown;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    prepare_uds_path(&uds_path)?;
    let listener = uds_windows::UnixListener::bind(&uds_path)?;
    listener.set_nonblocking(true)?;
    info!(
        path = %uds_path.display(),
        "Listening on Windows AF_UNIX UDS (NDJSON Node/Hub Protocol v1)"
    );

    let stop_flag = Arc::new(AtomicBool::new(false));
    let accept_stop = Arc::clone(&stop_flag);
    let (conn_tx, mut conn_rx) = mpsc::channel::<uds_windows::UnixStream>(16);

    let accept_thread = std::thread::Builder::new()
        .name("acpd-win-uds-accept".to_string())
        .spawn(move || {
            while !accept_stop.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _addr)) => {
                        let _ = stream.set_nonblocking(false);
                        if conn_tx.blocking_send(stream).is_err() {
                            break;
                        }
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(15));
                    }
                    Err(err) => {
                        if !accept_stop.load(Ordering::Relaxed) {
                            warn!(error = %err, "Windows AF_UNIX accept error");
                        }
                        break;
                    }
                }
            }
        })?;

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    info!(path = %uds_path.display(), "Shutting down Windows AF_UNIX UDS listener");
                    break;
                }
            }
            maybe_stream = conn_rx.recv() => {
                let Some(stream) = maybe_stream else { break; };
                info!(path = %uds_path.display(), "Accepted Windows AF_UNIX UDS peer");
                let eng = engine.clone();
                let peer_shutdown = shutdown_rx.clone();

                let Ok(read_stream) = stream.try_clone() else {
                    warn!("Failed to clone Windows AF_UNIX stream");
                    continue;
                };
                let mut write_stream = stream;
                let close_handle = write_stream.try_clone().ok();

                let (in_tx, in_rx) = mpsc::channel::<Envelope>(256);
                let (out_tx, mut out_rx) = mpsc::channel::<String>(256);

                let _ = std::thread::Builder::new()
                    .name("acpd-win-uds-read".to_string())
                    .spawn(move || {
                        let mut reader = BufReader::new(read_stream);
                        let mut line = String::new();
                        loop {
                            line.clear();
                            match reader.read_line(&mut line) {
                                Ok(0) => break,
                                Ok(_) => {
                                    let trimmed = line.trim();
                                    if trimmed.is_empty() {
                                        continue;
                                    }
                                    match serde_json::from_str::<Envelope>(trimmed) {
                                        Ok(env) => {
                                            if in_tx.blocking_send(env).is_err() {
                                                break;
                                            }
                                        }
                                        Err(err) => {
                                            warn!(error = %err, "Invalid NDJSON envelope on Windows UDS");
                                        }
                                    }
                                }
                                Err(_) => break,
                            }
                        }
                    });

                let _ = std::thread::Builder::new()
                    .name("acpd-win-uds-write".to_string())
                    .spawn(move || {
                        while let Some(mut line) = out_rx.blocking_recv() {
                            line.push('\n');
                            if write_stream.write_all(line.as_bytes()).is_err() {
                                break;
                            }
                            if write_stream.flush().is_err() {
                                break;
                            }
                        }
                        let _ = write_stream.shutdown(Shutdown::Both);
                    });

                tokio::spawn(async move {
                    serve_hub_peer(eng, in_rx, out_tx, heartbeat_interval, peer_shutdown).await;
                    if let Some(h) = close_handle {
                        let _ = h.shutdown(Shutdown::Both);
                    }
                });
            }
        }
    }

    stop_flag.store(true, Ordering::SeqCst);
    let _ = accept_thread.join();
    let _ = std::fs::remove_file(&uds_path);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use acpd_core::engine::EngineConfig;
    use acpd_core::now_rfc3339;
    use acpd_core::provider::load_provider_manifest_str;
    use serde_json::json;

    #[tokio::test]
    async fn uds_roundtrips_register_inventory_and_session_create() {
        let yaml = include_str!("../../../spec/providers/antigravity.yaml");
        let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
        let engine = AcpdEngine::new(EngineConfig {
            node_id: "acpd-uds-test".to_string(),
            node_name: "UDS Test Daemon".to_string(),
            manifests: vec![manifest],
            ..Default::default()
        })
        .await
        .expect("engine");

        let sock_dir = std::env::temp_dir().join(format!("acpd-uds-test-{}", std::process::id()));
        let sock_path = sock_dir.join("test.sock");
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let srv_path = sock_path.clone();
        let srv_engine = engine.clone();
        let server_handle = tokio::spawn(async move {
            serve_uds(srv_path, srv_engine, Duration::from_secs(30), shutdown_rx)
                .await
                .expect("serve_uds");
        });

        // Wait briefly for socket binding.
        for _ in 0..40 {
            if sock_path.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(sock_path.exists(), "UDS socket file should exist");

        // Connect as a real AF_UNIX peer on both Unix and Windows.
        let path_for_client = sock_path.clone();
        let result = tokio::task::spawn_blocking(move || -> (Envelope, Envelope, Envelope) {
            use std::io::{BufRead, BufReader, Write};
            #[cfg(windows)]
            let mut stream =
                uds_windows::UnixStream::connect(&path_for_client).expect("connect win uds");
            #[cfg(unix)]
            let mut stream = std::os::unix::net::UnixStream::connect(&path_for_client)
                .expect("connect unix uds");

            let read_clone = stream.try_clone().expect("clone");
            let mut reader = BufReader::new(read_clone);

            let mut line = String::new();
            reader.read_line(&mut line).expect("read register");
            let reg: Envelope = serde_json::from_str(line.trim()).expect("parse register");

            line.clear();
            reader.read_line(&mut line).expect("read inventory");
            let inv: Envelope = serde_json::from_str(line.trim()).expect("parse inventory");

            // Send session.create and verify correlated ack.
            let create = Envelope::new(
                "uds-create-1",
                "session.create",
                now_rfc3339(),
                json!({ "workspacePath": "/tmp/demo", "agentId": "agy", "title": "UDS Session" }),
            );
            let encoded = format!("{}\n", serde_json::to_string(&create).unwrap());
            stream.write_all(encoded.as_bytes()).expect("write create");
            stream.flush().expect("flush");

            line.clear();
            reader.read_line(&mut line).expect("read ack");
            let ack: Envelope = serde_json::from_str(line.trim()).expect("parse ack");
            (reg, inv, ack)
        })
        .await
        .expect("client task");

        assert_eq!(result.0.message_type, "node.register");
        assert_eq!(result.0.payload["nodeId"], "acpd-uds-test");
        assert_eq!(result.0.payload["kind"], "acpd_daemon");
        assert_eq!(result.1.message_type, "node.inventory");
        assert_eq!(result.2.message_type, "ack");
        assert_eq!(result.2.correlation_id.as_deref(), Some("uds-create-1"));
        assert_eq!(result.2.payload["session"]["title"], "UDS Session");

        let _ = shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(3), server_handle).await;
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    #[tokio::test]
    async fn ws_fallback_roundtrips_register_and_session_create() {
        let yaml = include_str!("../../../spec/providers/antigravity.yaml");
        let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
        let engine = AcpdEngine::new(EngineConfig {
            node_id: "acpd-ws-test".to_string(),
            node_name: "WS Test Daemon".to_string(),
            manifests: vec![manifest],
            ..Default::default()
        })
        .await
        .expect("engine");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let srv_engine = engine.clone();
        let server_handle = tokio::spawn(async move {
            serve_ws(listener, srv_engine, Duration::from_secs(30), shutdown_rx)
                .await
                .expect("serve_ws");
        });

        let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}"))
            .await
            .expect("connect ws");

        let first = ws.next().await.unwrap().unwrap();
        let reg: Envelope = serde_json::from_str(first.to_text().unwrap()).unwrap();
        assert_eq!(reg.message_type, "node.register");
        assert_eq!(reg.payload["nodeId"], "acpd-ws-test");

        let _ = shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(3), server_handle).await;
    }

    #[tokio::test]
    async fn http_ping_and_ws_agentcore_session_header_override_node_id() {
        let yaml = include_str!("../../../spec/providers/antigravity.yaml");
        let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
        let engine = AcpdEngine::new(EngineConfig {
            node_id: "acpd-default".to_string(),
            node_name: "AgentCore Sandbox".to_string(),
            manifests: vec![manifest],
            ..Default::default()
        })
        .await
        .expect("engine");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let srv_engine = engine.clone();
        let server_handle = tokio::spawn(async move {
            serve_ws(listener, srv_engine, Duration::from_secs(30), shutdown_rx)
                .await
                .expect("serve_ws");
        });

        // 1. Verify GET /ping returns 200 OK JSON matching AgentCore health contract.
        let mut ping_stream = TcpStream::connect(addr).await.expect("connect ping");
        ping_stream
            .write_all(b"GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("write ping");
        let mut raw_resp = String::new();
        ping_stream
            .read_to_string(&mut raw_resp)
            .await
            .expect("read ping");
        assert!(
            raw_resp.starts_with("HTTP/1.1 200 OK\r\n"),
            "unexpected /ping response: {raw_resp}"
        );
        let (_, body) = raw_resp.split_once("\r\n\r\n").expect("http body");
        let parsed: serde_json::Value = serde_json::from_str(body).expect("json body");
        assert_eq!(parsed["status"], "Healthy");
        assert!(parsed["time_of_last_update"].as_u64().unwrap_or(0) > 0);

        // 2. Verify GET /ws with AgentCore session header overrides nodeId in node.register.
        let session_id = "pgw-agentcore-session-1234567890abcdef";
        let mut req = format!("ws://{addr}/ws")
            .into_client_request()
            .expect("ws req");
        req.headers_mut().insert(
            "x-amzn-bedrock-agentcore-runtime-session-id",
            HeaderValue::from_str(session_id).unwrap(),
        );
        let (mut ws, _) = tokio_tungstenite::connect_async(req)
            .await
            .expect("connect /ws");
        let first = ws.next().await.unwrap().unwrap();
        let reg: Envelope = serde_json::from_str(first.to_text().unwrap()).unwrap();
        assert_eq!(reg.message_type, "node.register");
        assert_eq!(reg.payload["nodeId"], session_id);

        // Drain initial node.inventory so the connection is genuinely idle.
        let second = ws.next().await.unwrap().unwrap();
        let inv: Envelope = serde_json::from_str(second.to_text().unwrap()).unwrap();
        assert_eq!(inv.message_type, "node.inventory");

        // 3. Verify idle RFC 6455 Ping receives exactly ONE Pong without any text traffic.
        let ping_payload = b"hub-keepalive-ping".to_vec();
        ws.send(Message::Ping(ping_payload.clone()))
            .await
            .expect("send ping");
        let pong = tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .expect("pong timeout while idle")
            .expect("ws frame")
            .expect("ws ok");
        assert_eq!(pong, Message::Pong(ping_payload));

        // Ensure no duplicate Pong frame was emitted.
        let unexpected_extra = tokio::time::timeout(Duration::from_millis(150), ws.next()).await;
        assert!(
            unexpected_extra.is_err(),
            "expected exactly one Pong frame, but received extra frame: {unexpected_extra:?}"
        );

        let _ = shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(3), server_handle).await;
    }

    #[tokio::test]
    async fn outbound_worker_connects_with_bearer_header_and_exchanges_envelopes() {
        use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

        let yaml = include_str!("../../../spec/providers/antigravity.yaml");
        let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
        let engine = AcpdEngine::new(EngineConfig {
            node_id: "worker-outbound-1".to_string(),
            node_name: "Outbound Worker".to_string(),
            manifests: vec![manifest],
            ..Default::default()
        })
        .await
        .expect("engine");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let worker_handle = tokio::spawn(connect_outbound_ws(
            format!("ws://{addr}/v1/ws"),
            Some("pgw_test_ephemeral_token".to_string()),
            engine.clone(),
            Duration::from_secs(30),
            Duration::from_secs(1),
            shutdown_rx,
        ));

        let (tcp, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept())
            .await
            .expect("accept timeout")
            .expect("accept");

        let captured_auth = std::sync::Arc::new(std::sync::Mutex::new(None::<String>));
        let auth_clone = std::sync::Arc::clone(&captured_auth);
        let mut ws =
            tokio_tungstenite::accept_hdr_async(tcp, move |req: &Request, resp: Response| {
                let auth_val = req
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .map(ToOwned::to_owned);
                *auth_clone.lock().unwrap() = auth_val;
                Ok(resp)
            })
            .await
            .expect("accept ws");

        assert_eq!(
            captured_auth.lock().unwrap().as_deref(),
            Some("Bearer pgw_test_ephemeral_token")
        );

        let reg_msg = ws.next().await.unwrap().unwrap();
        let reg: Envelope = serde_json::from_str(reg_msg.to_text().unwrap()).unwrap();
        assert_eq!(reg.message_type, "node.register");
        assert_eq!(reg.payload["nodeId"], "worker-outbound-1");

        let inv_msg = ws.next().await.unwrap().unwrap();
        let inv: Envelope = serde_json::from_str(inv_msg.to_text().unwrap()).unwrap();
        assert_eq!(inv.message_type, "node.inventory");

        let _ = shutdown_tx.send(true);
        let res = tokio::time::timeout(Duration::from_secs(3), worker_handle)
            .await
            .expect("worker stop timeout")
            .expect("worker join");
        assert!(res.is_ok());
    }

    #[tokio::test]
    async fn outbound_worker_stops_cleanly_on_401_unauthorized() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let engine = AcpdEngine::new(EngineConfig {
            node_id: "worker-unauth".to_string(),
            node_name: "Unauth Worker".to_string(),
            ..Default::default()
        })
        .await
        .expect("engine");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);

        let hub_stub = tokio::spawn(async move {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = tcp.read(&mut buf).await;
            let _ = tcp
                .write_all(
                    b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
        });

        let res = tokio::time::timeout(
            Duration::from_secs(3),
            connect_outbound_ws(
                format!("ws://{addr}/v1/ws"),
                Some("pgw_revoked".to_string()),
                engine,
                Duration::from_secs(30),
                Duration::from_secs(1),
                shutdown_rx,
            ),
        )
        .await
        .expect("401 should exit immediately without hanging");
        assert!(res.is_ok());
        let _ = hub_stub.await;
    }

    #[test]
    fn apply_node_id_override_rewrites_child_completed_source_and_local_parent() {
        let mut local_env = Envelope::new(
            "msg-1",
            "orchestration.child_completed",
            "2026-12-26T00:00:00Z",
            serde_json::json!({
                "parentNodeId": "acpd-local",
                "parentSessionId": "parent-1",
                "childSessionId": "child-1",
                "sourceNodeId": "acpd-local",
                "sourceSessionId": "child-1",
                "status": "completed",
                "summary": "done",
                "completedAt": "2026-12-26T00:00:00Z",
                "notifyParentOnComplete": false
            }),
        );
        local_env.node_id = Some("acpd-local".to_string());

        let rewritten = apply_node_id_override(&local_env, Some("worker-override-9"));
        assert_eq!(rewritten.node_id.as_deref(), Some("worker-override-9"));
        assert_eq!(rewritten.payload["sourceNodeId"], "worker-override-9");
        assert_eq!(rewritten.payload["parentNodeId"], "worker-override-9");

        // Cross-node parentNodeId must be preserved while sourceNodeId is rewritten.
        let mut remote_parent_env = local_env.clone();
        remote_parent_env.payload["parentNodeId"] = serde_json::json!("desktop-home-1");
        let rewritten_remote =
            apply_node_id_override(&remote_parent_env, Some("worker-override-9"));
        assert_eq!(
            rewritten_remote.payload["sourceNodeId"],
            "worker-override-9"
        );
        assert_eq!(rewritten_remote.payload["parentNodeId"], "desktop-home-1");

        // `session.delta` and `session.snapshot` rewrite local `child_completion.sourceNodeId`
        // while preserving remote child source nodes verbatim.
        let mut delta_env = Envelope::new(
            "msg-delta-1",
            "session.delta",
            "2026-12-28T09:50:00Z",
            serde_json::json!({
                "sessionId": "parent-1",
                "seq": 1,
                "ops": [
                    {
                        "op": "entry_append",
                        "entry": {
                            "type": "child_completion",
                            "id": "cc-local",
                            "timestamp": "2026-12-28T09:50:00Z",
                            "childSessionId": "child-1",
                            "sourceNodeId": "acpd-local",
                            "status": "completed"
                        }
                    },
                    {
                        "op": "entry_append",
                        "entry": {
                            "type": "child_completion",
                            "id": "cc-remote",
                            "timestamp": "2026-12-28T09:50:01Z",
                            "childSessionId": "child-2",
                            "sourceNodeId": "desktop-home-1",
                            "status": "completed"
                        }
                    }
                ]
            }),
        );
        delta_env.node_id = Some("acpd-local".to_string());
        let rewritten_delta = apply_node_id_override(&delta_env, Some("worker-override-9"));
        assert_eq!(
            rewritten_delta.payload["ops"][0]["entry"]["sourceNodeId"],
            "worker-override-9"
        );
        assert_eq!(
            rewritten_delta.payload["ops"][1]["entry"]["sourceNodeId"],
            "desktop-home-1"
        );

        let mut snap_env = Envelope::new(
            "msg-snap-1",
            "session.snapshot",
            "2026-12-28T09:50:02Z",
            serde_json::json!({
                "entries": [
                    {
                        "type": "child_completion",
                        "id": "cc-local",
                        "timestamp": "2026-12-28T09:50:00Z",
                        "childSessionId": "child-1",
                        "sourceNodeId": "acpd-local",
                        "status": "completed"
                    },
                    {
                        "type": "child_completion",
                        "id": "cc-remote",
                        "timestamp": "2026-12-28T09:50:01Z",
                        "childSessionId": "child-2",
                        "sourceNodeId": "desktop-home-1",
                        "status": "completed"
                    }
                ]
            }),
        );
        snap_env.node_id = Some("acpd-local".to_string());
        let rewritten_snap = apply_node_id_override(&snap_env, Some("worker-override-9"));
        assert_eq!(
            rewritten_snap.payload["entries"][0]["sourceNodeId"],
            "worker-override-9"
        );
        assert_eq!(
            rewritten_snap.payload["entries"][1]["sourceNodeId"],
            "desktop-home-1"
        );

        let mut peek_env = Envelope::new(
            "msg-peek-1",
            "session.branch.peek.result",
            "2026-12-28T09:50:03Z",
            serde_json::json!({
                "mainlineDelta": [
                    {
                        "type": "child_completion",
                        "id": "cc-peek-local",
                        "timestamp": "2026-12-28T09:50:00Z",
                        "childSessionId": "child-1",
                        "sourceNodeId": "acpd-local",
                        "status": "completed"
                    },
                    {
                        "type": "child_completion",
                        "id": "cc-peek-remote",
                        "timestamp": "2026-12-28T09:50:01Z",
                        "childSessionId": "child-2",
                        "sourceNodeId": "desktop-home-1",
                        "status": "completed"
                    }
                ],
                "peerEntries": [
                    {
                        "type": "child_completion",
                        "id": "cc-peer-local",
                        "timestamp": "2026-12-28T09:50:02Z",
                        "childSessionId": "child-3",
                        "sourceNodeId": "acpd-local",
                        "status": "completed"
                    }
                ]
            }),
        );
        peek_env.node_id = Some("acpd-local".to_string());
        let rewritten_peek = apply_node_id_override(&peek_env, Some("worker-override-9"));
        assert_eq!(
            rewritten_peek.payload["mainlineDelta"][0]["sourceNodeId"],
            "worker-override-9"
        );
        assert_eq!(
            rewritten_peek.payload["mainlineDelta"][1]["sourceNodeId"],
            "desktop-home-1"
        );
        assert_eq!(
            rewritten_peek.payload["peerEntries"][0]["sourceNodeId"],
            "worker-override-9"
        );
    }

    #[test]
    fn normalize_inbound_maps_overridden_node_ids_symmetrically_back_to_engine_node_id() {
        let cases = [
            ("orchestration.child_completed", "parentNodeId"),
            ("session.create", "parentNodeId"),
            ("session.hydrate", "parentNodeId"),
            ("orchestration.send_to_session", "callerNodeId"),
            ("session.dispatch", "callerNodeId"),
            ("prompt.send", "sourceNodeId"),
            ("session.prompt", "sourceNodeId"),
        ];
        for (msg_type, field) in cases {
            let mut matching = Envelope::new(
                "msg-in-match",
                msg_type,
                "2026-12-26T00:00:00Z",
                serde_json::json!({ field: "worker-override-9" }),
            );
            normalize_inbound_for_node_id_override(
                &mut matching,
                Some("worker-override-9"),
                "acpd-local",
            );
            assert_eq!(
                matching.payload[field], "acpd-local",
                "{msg_type}.{field} should map override -> engine_node_id"
            );

            // Distinct remote node IDs must remain untouched.
            let mut remote = Envelope::new(
                "msg-in-remote",
                msg_type,
                "2026-12-26T00:00:00Z",
                serde_json::json!({ field: "desktop-home-1" }),
            );
            normalize_inbound_for_node_id_override(
                &mut remote,
                Some("worker-override-9"),
                "acpd-local",
            );
            assert_eq!(
                remote.payload[field], "desktop-home-1",
                "{msg_type}.{field} must preserve distinct remote node id"
            );
        }
    }

    #[tokio::test]
    async fn outbound_worker_backoff_grows_on_repeated_1009_and_no_progress_drops() {
        use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
        use tokio_tungstenite::tungstenite::protocol::CloseFrame;

        let engine = AcpdEngine::new(EngineConfig {
            node_id: "worker-1009-backoff".to_string(),
            node_name: "Backoff Worker".to_string(),
            ..Default::default()
        })
        .await
        .expect("engine");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let worker_handle = tokio::spawn(connect_outbound_ws(
            format!("ws://{addr}/v1/ws"),
            None,
            engine,
            Duration::from_secs(30),
            Duration::from_secs(4),
            shutdown_rx,
        ));

        // Accept 3 connections; on each, read node.register + node.inventory and close with 1009.
        // Initial backoff is 500ms: on fixed code, gap 1->2 is ~500ms and gap 2->3 is ~1000ms.
        // On buggy code that resets `backoff = initial_backoff` in Ok((ws_stream, _)), gap 2->3 stays ~500ms.
        let mut accept_instants = Vec::new();
        for _ in 0..3 {
            let (tcp, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
                .await
                .expect("accept timeout")
                .expect("accept");
            accept_instants.push(tokio::time::Instant::now());
            let mut ws = tokio_tungstenite::accept_async(tcp)
                .await
                .expect("accept ws");
            // Drain node.register and node.inventory (control-plane only, not business progress).
            let _ = ws.next().await;
            let _ = ws.next().await;
            let _ = ws
                .send(Message::Close(Some(CloseFrame {
                    code: CloseCode::Size,
                    reason: std::borrow::Cow::Borrowed("message too big"),
                })))
                .await;
            let _ = ws.close(None).await;
        }

        let _ = shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(3), worker_handle).await;

        let gap1 = accept_instants[1].duration_since(accept_instants[0]);
        let gap2 = accept_instants[2].duration_since(accept_instants[1]);
        assert!(
            gap2 >= Duration::from_millis(850),
            "expected exponential backoff growth on repeated 1009 without progress: gap1={gap1:?}, gap2={gap2:?}"
        );
    }

    #[tokio::test]
    async fn send_envelope_blocks_oversized_utf8_frame_and_emits_compact_error() {
        let (tx, mut rx) = mpsc::channel::<String>(8);
        // 13 MiB UTF-8 payload (> 12 MiB sender ceiling, < 16 MiB Hub limit).
        let huge_text = "测".repeat(4_500_000); // 13.5 MB UTF-8 bytes
        let mut env = Envelope::new(
            "msg-huge-1",
            "session.snapshot",
            now_rfc3339(),
            json!({
                "sessionId": "sess-oversized",
                "blob": huge_text,
            }),
        );
        env.correlation_id = Some("sub-corr-1".to_string());
        env.node_id = Some("acpd-test".to_string());

        let res = send_envelope(&tx, &env).await;
        assert!(
            res.is_ok(),
            "oversized envelope should be blocked cleanly without killing channel"
        );

        let emitted = rx
            .try_recv()
            .expect("should emit compact error envelope for correlated oversized frame");
        assert!(
            emitted.len() < 4096,
            "emitted frame must be compact error, got {} bytes",
            emitted.len()
        );
        let parsed: Envelope = serde_json::from_str(&emitted).expect("parse error envelope");
        assert_eq!(parsed.message_type, "error");
        assert_eq!(parsed.correlation_id.as_deref(), Some("sub-corr-1"));
        assert_eq!(parsed.payload["code"], "payload_too_large");
    }

    #[tokio::test]
    async fn outbound_worker_refills_only_after_stable_business_progress_and_ignores_auto_resubscribe_and_unknown_types(
    ) {
        let yaml = include_str!("../../../spec/providers/antigravity.yaml");
        let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
        let engine = AcpdEngine::new(EngineConfig {
            node_id: "worker-progress-refill".to_string(),
            node_name: "Progress Worker".to_string(),
            manifests: vec![manifest],
            ..Default::default()
        })
        .await
        .expect("engine");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let worker_handle = tokio::spawn(connect_outbound_ws_with_stable_window(
            format!("ws://{addr}/v1/ws"),
            None,
            engine,
            Duration::from_secs(30),
            Duration::from_secs(4),
            Duration::from_millis(120),
            shutdown_rx,
        ));

        let mut accept_instants = Vec::new();
        let mut created_session_id = String::new();
        for turn in 0..5 {
            let (tcp, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
                .await
                .expect("accept timeout")
                .expect("accept");
            accept_instants.push(tokio::time::Instant::now());
            let mut ws = tokio_tungstenite::accept_async(tcp)
                .await
                .expect("accept ws");
            // Drain register + inventory.
            let _ = ws.next().await;
            let _ = ws.next().await;

            match turn {
                0 => {
                    // Turn 0: real session.create + ack, but drop immediately (< 120ms stability window) -> 500ms.
                    let create = Envelope::new(
                        "create-0",
                        "session.create",
                        now_rfc3339(),
                        json!({ "workspacePath": "/tmp/demo", "agentId": "agy", "title": "Seed" }),
                    );
                    ws.send(Message::Text(serde_json::to_string(&create).unwrap()))
                        .await
                        .expect("send create");
                    let ack_msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
                        .await
                        .expect("ack timeout")
                        .expect("ack frame")
                        .expect("ack ok");
                    let ack: Envelope = serde_json::from_str(ack_msg.to_text().unwrap()).unwrap();
                    created_session_id = ack.payload["session"]["id"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string();
                }
                1 => {
                    // Turn 1: auto-resubscribe (session.subscribe -> session.snapshot) + unknown type,
                    // held past stability window (>= 120ms) -> MUST NOT refill (backoff grows to 1000ms).
                    let sub = Envelope::new(
                        "autosub-1",
                        "session.subscribe",
                        now_rfc3339(),
                        json!({ "nodeId": "worker-progress-refill", "sessionId": created_session_id }),
                    );
                    ws.send(Message::Text(serde_json::to_string(&sub).unwrap()))
                        .await
                        .expect("send subscribe");
                    let _ = tokio::time::timeout(Duration::from_secs(2), ws.next()).await;
                    let unknown =
                        Envelope::new("unk-1", "custom.unknown.probe", now_rfc3339(), json!({}));
                    ws.send(Message::Text(serde_json::to_string(&unknown).unwrap()))
                        .await
                        .expect("send unknown");
                    tokio::time::sleep(Duration::from_millis(160)).await;
                }
                2 => {
                    // Turn 2: real session.create + ack AND held past stability window (>= 120ms)
                    // with clean non-1009 close -> REFILLS back to 500ms!
                    let create = Envelope::new(
                        "create-2",
                        "session.create",
                        now_rfc3339(),
                        json!({ "workspacePath": "/tmp/demo", "agentId": "agy", "title": "Stable" }),
                    );
                    ws.send(Message::Text(serde_json::to_string(&create).unwrap()))
                        .await
                        .expect("send create");
                    let _ = tokio::time::timeout(Duration::from_secs(2), ws.next()).await;
                    tokio::time::sleep(Duration::from_millis(160)).await;
                }
                3 => {
                    // Turn 3: real session.create + ack + held past stability window,
                    // BUT closed with WS 1009 -> MUST NOT refill!
                    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
                    let create = Envelope::new(
                        "create-3",
                        "session.create",
                        now_rfc3339(),
                        json!({ "workspacePath": "/tmp/demo", "agentId": "agy", "title": "TooBig" }),
                    );
                    ws.send(Message::Text(serde_json::to_string(&create).unwrap()))
                        .await
                        .expect("send create");
                    let _ = tokio::time::timeout(Duration::from_secs(2), ws.next()).await;
                    tokio::time::sleep(Duration::from_millis(160)).await;
                    let _ = ws
                        .send(Message::Close(Some(CloseFrame {
                            code: CloseCode::Size,
                            reason: std::borrow::Cow::Borrowed("message too big"),
                        })))
                        .await;
                    let _ = ws.close(None).await;
                }
                _ => {}
            }
            drop(ws);
        }

        let _ = shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(3), worker_handle).await;

        // Gap after turn 1 (auto-resubscribe + unknown even after 160ms): ~1000ms (plus 160ms dwell).
        let wait_after_turn1 = accept_instants[2].duration_since(accept_instants[1]);
        // Gap after turn 2 (real business progress + 160ms dwell): ~500ms (plus 160ms dwell).
        let wait_after_turn2 = accept_instants[3].duration_since(accept_instants[2]);
        // Gap after turn 3 (1009 after 160ms dwell): ~1000ms (plus 160ms dwell, did not refill!).
        let wait_after_turn3 = accept_instants[4].duration_since(accept_instants[3]);

        assert!(
            wait_after_turn1 >= Duration::from_millis(1000),
            "auto-resubscribe + unknown type must NOT refill backoff: wait1={wait_after_turn1:?}"
        );
        assert!(
            wait_after_turn2 < Duration::from_millis(950),
            "stable business progress should refill backoff to ~500ms: wait2={wait_after_turn2:?}"
        );
        assert!(
            wait_after_turn3 >= Duration::from_millis(1000),
            "WS 1009 must NOT refill backoff even after stable business progress: wait3={wait_after_turn3:?}"
        );
    }

    #[tokio::test]
    async fn outbound_worker_backoff_grows_on_auto_resubscribe_or_short_lived_business_turns() {
        let yaml = include_str!("../../../spec/providers/antigravity.yaml");
        let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
        let engine = AcpdEngine::new(EngineConfig {
            node_id: "worker-short-stability".to_string(),
            node_name: "Short Stability Worker".to_string(),
            manifests: vec![manifest],
            ..Default::default()
        })
        .await
        .expect("engine");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let worker_handle = tokio::spawn(connect_outbound_ws(
            format!("ws://{addr}/v1/ws"),
            None,
            engine,
            Duration::from_secs(30),
            Duration::from_secs(4),
            shutdown_rx,
        ));

        // 3 turns: each turn opens, receives session.create + ack AND a Ping (less than 60s),
        // then disconnects immediately. Backoff MUST grow (500ms -> 1000ms) instead of refilling.
        let mut accept_instants = Vec::new();
        for turn in 0..3 {
            let (tcp, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
                .await
                .expect("accept timeout")
                .expect("accept");
            accept_instants.push(tokio::time::Instant::now());
            let mut ws = tokio_tungstenite::accept_async(tcp)
                .await
                .expect("accept ws");
            let _ = ws.next().await; // register
            let _ = ws.next().await; // inventory

            let create = Envelope::new(
                format!("short-create-{turn}"),
                "session.create",
                now_rfc3339(),
                json!({ "workspacePath": "/tmp/demo", "agentId": "agy", "title": "Short" }),
            );
            ws.send(Message::Text(serde_json::to_string(&create).unwrap()))
                .await
                .expect("send create");
            let _ = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .expect("ack timeout");

            // Even with a Ping right after ack, connection stayed open < 60s -> MUST NOT refill!
            let ping = b"short-ping".to_vec();
            ws.send(Message::Ping(ping.clone()))
                .await
                .expect("send ping");
            let _ = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let frame = ws.next().await.expect("ws frame").expect("ws ok");
                    if matches!(frame, Message::Pong(_)) {
                        return;
                    }
                }
            })
            .await;

            drop(ws);
        }

        let _ = shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(3), worker_handle).await;

        let gap1 = accept_instants[1].duration_since(accept_instants[0]);
        let gap2 = accept_instants[2].duration_since(accept_instants[1]);
        assert!(
            gap2 >= Duration::from_millis(850),
            "short-lived (< 60s) business turn must NOT refill backoff: gap1={gap1:?}, gap2={gap2:?}"
        );
    }

    #[tokio::test]
    async fn ws_catalog_snapshot_detail_pull_and_entry_asset_http_stream_e2e() {
        use acpd_core::hub::MAX_WIRE_PAGE_BYTES;
        use acpd_core::transfer::{base64_encode, sha256_bytes_hex};

        let engine = AcpdEngine::new(EngineConfig {
            node_id: "worker-asset-e2e".to_string(),
            node_name: "Asset E2E Worker".to_string(),
            ..Default::default()
        })
        .await
        .expect("engine");

        // Build a synthetic 2 MiB PNG image stored inside a tool call (both content[] and rawOutput).
        let mut raw_png = vec![0u8; 2 * 1024 * 1024];
        raw_png[..8].copy_from_slice(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]);
        for (i, b) in raw_png.iter_mut().enumerate().skip(8) {
            *b = (i % 241) as u8;
        }
        let expected_sha = sha256_bytes_hex(&raw_png);
        let b64 = base64_encode(&raw_png);

        let sid = "sess-asset-e2e";
        let hydrate = Envelope::new(
            "h-e2e",
            "session.hydrate",
            now_rfc3339(),
            json!({
                "sessionId": sid,
                "agentId": "agy",
                "workspacePath": "/tmp/synth-e2e-ws",
                "title": "Asset E2E",
                "initialSeq": 1,
                "entries": [
                    {
                        "type": "tool_call",
                        "id": "tc-img-e2e",
                        "timestamp": now_rfc3339(),
                        "toolCallId": "call-img-e2e",
                        "title": "Generate image",
                        "kind": "other",
                        "status": "completed",
                        "content": [
                            {
                                "type": "content",
                                "content": {
                                    "type": "image",
                                    "data": b64,
                                    "mimeType": "image/png"
                                }
                            }
                        ],
                        "rawInput": { "prompt": "synthetic scene" },
                        "rawOutput": { "image": b64 }
                    }
                ]
            }),
        );
        engine.handle_envelope(hydrate).await;

        // Spin up a local stub Hub accepting BOTH the WS worker connection AND the HTTP PUT upload
        // on the same TCP listener (matching how polyglot-server serves /v1/ws and /v1/nodes/...).
        let hub_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hub_addr = hub_listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let worker_handle = tokio::spawn(connect_outbound_ws(
            format!("ws://{hub_addr}/v1/ws"),
            Some("pgw_e2e_token".to_string()),
            engine.clone(),
            Duration::from_secs(30),
            Duration::from_secs(1),
            shutdown_rx,
        ));

        // Accept outbound WS connection from worker.
        let (ws_tcp, _) = tokio::time::timeout(Duration::from_secs(3), hub_listener.accept())
            .await
            .expect("ws accept timeout")
            .expect("ws accept");
        let mut ws = tokio_tungstenite::accept_async(ws_tcp)
            .await
            .expect("accept ws");
        let _ = ws.next().await; // node.register
        let _ = ws.next().await; // node.inventory

        // 1. Subscribe and verify catalog snapshot <= 256 KiB with zero base64.
        let sub = Envelope::new(
            "sub-e2e-1",
            "session.subscribe",
            now_rfc3339(),
            json!({ "nodeId": "worker-asset-e2e", "sessionId": sid, "trigger": "manual" }),
        );
        ws.send(Message::Text(serde_json::to_string(&sub).unwrap()))
            .await
            .unwrap();
        let snap_raw = tokio::time::timeout(Duration::from_secs(3), ws.next())
            .await
            .expect("snap timeout")
            .expect("snap frame")
            .expect("snap ok")
            .into_text()
            .unwrap();
        assert!(
            snap_raw.len() <= MAX_WIRE_PAGE_BYTES,
            "snapshot frame {} exceeded 256 KiB",
            snap_raw.len()
        );
        let snap_env: Envelope = serde_json::from_str(&snap_raw).unwrap();
        assert_eq!(snap_env.message_type, "session.snapshot");
        assert_eq!(snap_env.payload["totalEntryCount"], 1);
        assert_eq!(
            snap_env.payload["entries"][0]["details"][0]["kind"],
            "tool_input"
        );

        // 2. Request detail on demand via session.entry.detail.get.
        let det_req = Envelope::new(
            "det-e2e-1",
            "session.entry.detail.get",
            now_rfc3339(),
            json!({
                "nodeId": "worker-asset-e2e",
                "sessionId": sid,
                "target": { "kind": "entry", "entryId": "tc-img-e2e", "traceEntryId": null },
                "cursor": null
            }),
        );
        ws.send(Message::Text(serde_json::to_string(&det_req).unwrap()))
            .await
            .unwrap();
        let det_raw = tokio::time::timeout(Duration::from_secs(3), ws.next())
            .await
            .expect("detail timeout")
            .expect("detail frame")
            .expect("detail ok")
            .into_text()
            .unwrap();
        assert!(det_raw.len() <= MAX_WIRE_PAGE_BYTES);
        let det_env: Envelope = serde_json::from_str(&det_raw).unwrap();
        assert_eq!(det_env.message_type, "session.entry.detail.result");
        assert_eq!(det_env.correlation_id.as_deref(), Some("det-e2e-1"));

        // 3. Issue node.file.stream.pull(kind="entry_asset") and capture raw PUT upload on hub_listener.
        let pull_req = Envelope::new(
            "pull-e2e-1",
            "node.file.stream.pull",
            now_rfc3339(),
            json!({
                "streamId": "fs_e2e_ok",
                "source": {
                    "kind": "entry_asset",
                    "sessionId": sid,
                    "entryId": "tc-img-e2e",
                    "traceEntryId": null,
                    "assetId": "img-0"
                }
            }),
        );
        ws.send(Message::Text(serde_json::to_string(&pull_req).unwrap()))
            .await
            .unwrap();

        let (mut http_tcp, _) = tokio::time::timeout(Duration::from_secs(5), hub_listener.accept())
            .await
            .expect("http put accept timeout")
            .expect("http put accept");

        // Read HTTP headers + exact Content-Length body.
        let mut head_buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let header_end = loop {
            let n = http_tcp.read(&mut tmp).await.unwrap();
            assert!(n > 0, "unexpected EOF before HTTP header end");
            head_buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = head_buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };
        let header_str = String::from_utf8_lossy(&head_buf[..header_end]).to_string();
        assert!(
            header_str
                .starts_with("PUT /v1/nodes/worker-asset-e2e/file-streams/fs_e2e_ok HTTP/1.1\r\n"),
            "unexpected PUT request line: {header_str}"
        );
        assert!(header_str.contains("Authorization: Bearer pgw_e2e_token\r\n"));
        assert!(header_str.contains("Content-Type: image/png\r\n"));
        assert!(header_str.contains(&format!("ETag: \"{expected_sha}\"\r\n")));

        let mut body = head_buf[header_end..].to_vec();
        while body.len() < raw_png.len() {
            let n = http_tcp.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            body.extend_from_slice(&tmp[..n]);
        }
        http_tcp
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
            .await
            .unwrap();
        assert_eq!(body.len(), raw_png.len());
        assert_eq!(body, raw_png);

        // 4. Matching If-None-Match short-circuits with 304 not_modified over WS without PUT.
        let pull_304 = Envelope::new(
            "pull-e2e-304",
            "node.file.stream.pull",
            now_rfc3339(),
            json!({
                "streamId": "fs_e2e_304",
                "ifNoneMatch": format!("\"{expected_sha}\""),
                "source": {
                    "kind": "entry_asset",
                    "sessionId": sid,
                    "entryId": "tc-img-e2e",
                    "traceEntryId": null,
                    "assetId": "img-0"
                }
            }),
        );
        ws.send(Message::Text(serde_json::to_string(&pull_304).unwrap()))
            .await
            .unwrap();
        let err_304: Envelope = serde_json::from_str(
            tokio::time::timeout(Duration::from_secs(3), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .to_text()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(err_304.message_type, "node.file.stream.error");
        assert_eq!(err_304.payload["streamId"], "fs_e2e_304");
        assert_eq!(err_304.payload["code"], "not_modified");
        assert_eq!(err_304.payload["statusCode"], 304);

        // 5. Missing assetId emits 404 asset_not_found.
        let pull_404 = Envelope::new(
            "pull-e2e-404",
            "node.file.stream.pull",
            now_rfc3339(),
            json!({
                "streamId": "fs_e2e_404",
                "source": {
                    "kind": "entry_asset",
                    "sessionId": sid,
                    "entryId": "tc-img-e2e",
                    "traceEntryId": null,
                    "assetId": "img-99"
                }
            }),
        );
        ws.send(Message::Text(serde_json::to_string(&pull_404).unwrap()))
            .await
            .unwrap();
        let err_404: Envelope = serde_json::from_str(
            tokio::time::timeout(Duration::from_secs(3), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .to_text()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(err_404.message_type, "node.file.stream.error");
        assert_eq!(err_404.payload["streamId"], "fs_e2e_404");
        assert_eq!(err_404.payload["code"], "asset_not_found");
        assert_eq!(err_404.payload["statusCode"], 404);

        // 6. Path outside workspace roots emits 403 forbidden.
        let outside_file =
            std::env::temp_dir().join(format!("polyglot-outside-{}.txt", uuid::Uuid::new_v4()));
        std::fs::write(&outside_file, b"synthetic-outside").unwrap();
        let pull_403 = Envelope::new(
            "pull-e2e-403",
            "node.file.stream.pull",
            now_rfc3339(),
            json!({
                "streamId": "fs_e2e_403",
                "source": {
                    "kind": "path",
                    "path": outside_file.to_string_lossy().to_string(),
                    "workspacePath": "/tmp/synth-ws"
                }
            }),
        );
        ws.send(Message::Text(serde_json::to_string(&pull_403).unwrap()))
            .await
            .unwrap();
        let err_403: Envelope = serde_json::from_str(
            tokio::time::timeout(Duration::from_secs(3), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .to_text()
                .unwrap(),
        )
        .unwrap();
        let _ = std::fs::remove_file(&outside_file);
        assert_eq!(err_403.message_type, "node.file.stream.error");
        assert_eq!(err_403.payload["streamId"], "fs_e2e_403");
        assert_eq!(err_403.payload["code"], "forbidden");
        assert_eq!(err_403.payload["statusCode"], 403);

        let _ = shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(3), worker_handle).await;
    }

    #[test]
    fn outbound_scheduler_orders_same_session_snapshot_before_delta_without_blocking_other_sessions(
    ) {
        let mut sched = OutboundFrameScheduler::default();

        // Session A queues snapshot(10), then delta(11), while Session B concurrently emits delta(1),
        // then Session A queues a second snapshot(12) followed by delta(13).
        sched.push(OutboundDataFrame::SessionSnapshot {
            session_id: "sess-a".to_string(),
            payload: "snap-a-10".to_string(),
        });
        sched.push(OutboundDataFrame::SessionDelta {
            session_id: "sess-a".to_string(),
            payload: "delta-a-11".to_string(),
        });
        sched.push(OutboundDataFrame::SessionDelta {
            session_id: "sess-b".to_string(),
            payload: "delta-b-1".to_string(),
        });
        sched.push(OutboundDataFrame::SessionSnapshot {
            session_id: "sess-a".to_string(),
            payload: "snap-a-12".to_string(),
        });
        sched.push(OutboundDataFrame::SessionDelta {
            session_id: "sess-a".to_string(),
            payload: "delta-a-13".to_string(),
        });

        let mut emitted = Vec::new();
        while let Some(p) = sched.pop_next() {
            emitted.push(p);
        }

        // Session B's delta must not be blocked by Session A's snapshot.
        assert_eq!(emitted[0], "delta-b-1");
        // For Session A, snapshot 10 precedes delta 11, which precedes snapshot 12, which precedes delta 13.
        let sess_a_only: Vec<&str> = emitted
            .iter()
            .filter(|s| s.contains("-a-"))
            .map(String::as_str)
            .collect();
        assert_eq!(
            sess_a_only,
            vec!["snap-a-10", "delta-a-11", "snap-a-12", "delta-a-13"]
        );
    }

    #[tokio::test]
    async fn ws_concurrent_snapshot_and_delta_preserve_strict_last_plus_one_order_with_zero_resyncs(
    ) {
        let engine = AcpdEngine::new(EngineConfig {
            node_id: "node-order-e2e".to_string(),
            node_name: "Order E2E".to_string(),
            ..Default::default()
        })
        .await
        .expect("engine");

        let sid = "sess-order-e2e";
        engine
            .handle_envelope(Envelope::new(
                "h-ord",
                "session.hydrate",
                now_rfc3339(),
                json!({
                    "sessionId": sid,
                    "agentId": "agy",
                    "workspacePath": "/tmp/synth-ws",
                    "title": "Order Session",
                    "initialSeq": 10,
                    "entries": [
                        {
                            "type": "user_prompt",
                            "id": "u-0",
                            "timestamp": "2026-12-30T10:00:00Z",
                            "text": "hello"
                        }
                    ]
                }),
            ))
            .await;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let srv_engine = engine.clone();
        let srv_handle = tokio::spawn(async move {
            let _ = serve_ws(listener, srv_engine, Duration::from_secs(60), shutdown_rx).await;
        });

        let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/v1/ws"))
            .await
            .unwrap();

        // Drain initial node.register and node.inventory.
        for _ in 0..2 {
            let _ = tokio::time::timeout(Duration::from_secs(3), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }

        // Send session.subscribe, then immediately update session title to emit a concurrent delta.
        let sub_env = Envelope::new(
            "sub-ord-1",
            "session.subscribe",
            now_rfc3339(),
            json!({ "sessionId": sid }),
        );
        let upd_env = Envelope::new(
            "upd-ord-1",
            "session.update",
            now_rfc3339(),
            json!({ "sessionId": sid, "title": "Updated Title After Subscribe" }),
        );
        ws.send(Message::Text(serde_json::to_string(&sub_env).unwrap()))
            .await
            .unwrap();
        ws.send(Message::Text(serde_json::to_string(&upd_env).unwrap()))
            .await
            .unwrap();

        // Strict last+1 receiver over real WebSocket frames.
        let mut saw_snapshot = false;
        let mut saw_delta = false;
        let mut last_seq = 0u64;
        let mut resyncs = 0usize;
        let mut final_title = String::new();

        for _ in 0..8 {
            let Ok(Some(Ok(msg))) = tokio::time::timeout(Duration::from_secs(2), ws.next()).await
            else {
                break;
            };
            let Ok(text) = msg.to_text() else {
                continue;
            };
            let env: Envelope = serde_json::from_str(text).unwrap();
            match env.message_type.as_str() {
                "session.snapshot" => {
                    saw_snapshot = true;
                    last_seq = env.payload["seq"].as_u64().unwrap();
                    if let Some(t) = env.payload["header"]["title"].as_str() {
                        final_title = t.to_string();
                    }
                }
                "session.delta" => {
                    saw_delta = true;
                    assert!(
                        saw_snapshot,
                        "same-session delta must NEVER arrive before queued session.snapshot"
                    );
                    let seq = env.payload["seq"].as_u64().unwrap();
                    if seq != last_seq + 1 {
                        resyncs += 1;
                    } else {
                        last_seq = seq;
                    }
                    if let Some(ops) = env.payload["ops"].as_array() {
                        for op in ops {
                            if op["op"] == "session_meta_update" {
                                if let Some(t) = op["title"].as_str() {
                                    final_title = t.to_string();
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
            if saw_snapshot && (saw_delta || final_title == "Updated Title After Subscribe") {
                break;
            }
        }

        assert!(saw_snapshot, "must receive baseline session.snapshot");
        assert_eq!(resyncs, 0, "strict last+1 receiver must have 0 resyncs");
        assert_eq!(
            final_title, "Updated Title After Subscribe",
            "final client title must match authoritative node state"
        );

        let _ = shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(3), srv_handle).await;
    }
}
