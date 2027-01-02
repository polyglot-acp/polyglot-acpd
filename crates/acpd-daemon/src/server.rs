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

#[allow(clippy::too_many_arguments)]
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
