//! Deterministic Chaos & Liveness Invariant Suite.
//!
//! Exercises boundary-only fault injection over `tokio::io::duplex` across all session-exclusive
//! operations (`session.compact` native RPC & `/compact` fallback, `prompt.send`, cold connect,
//! `session/load`, per-turn config overrides, `force_interrupt` steer, `session.disconnect`,
//! reactive daemon wakeups, `session.hydrate`, and `session.mainline.reset`).
//!
//! Zero `tokio::time::sleep` polling and zero private `*_for_test` hooks: synchronization uses
//! `tokio::sync::Notify` barriers and Hub Protocol v1 `session.subscribe` / `session.delta`
//! boundary probes.

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{broadcast, Notify};

use super::*;
use crate::acp::{CompactionStatus, JsonRpcFrame, ToolCallStatus};
use crate::config::{RuntimeConfig, TimeoutBudget};
use crate::hub::*;
use crate::provider::load_provider_manifest_str;

#[derive(Debug, Clone, Copy)]
pub(super) enum DropPoint {
    SessionSetup,
    CompactRpc,
    SlashCompact,
    PromptTurn,
    AfterPermissionRequest,
}

#[derive(Debug, Clone)]
pub(super) enum ChaosBehavior {
    Healthy {
        advertise_compact_rpc: bool,
    },
    HealthyWithActiveGoal,
    ErrorOnPrompt,
    HangOnPermissionRequest,
    HangOnCompactRpc {
        ignore_cancel: bool,
    },
    HangOnSlashCompact {
        ignore_cancel: bool,
    },
    HangOnPromptTurn {
        ignore_cancel: bool,
        emit_tool: bool,
    },
    HangOnSessionSetup,
    HangOnSessionLoad,
    HangOnConfigOption {
        target_value: Option<&'static str>,
    },
    DropPeer(DropPoint),
    ReactiveDaemonWakeupWithFailedToolHang {
        ignore_cancel: bool,
    },
    SlashCompactRequestsPermissionThenHangs,
    DaemonYieldThenResolveDuringCompact,
    CompactEmitsTerminalUpdateThenHangs,
}

/// Drop guard counting every active mock server transport spawned by [`ChaosTransportFactory`].
struct LiveTransportGuard {
    live_count: Arc<AtomicUsize>,
    zero_notify: Arc<Notify>,
}

impl LiveTransportGuard {
    fn acquire(live_count: Arc<AtomicUsize>, zero_notify: Arc<Notify>) -> Self {
        live_count.fetch_add(1, Ordering::AcqRel);
        Self {
            live_count,
            zero_notify,
        }
    }
}

impl Drop for LiveTransportGuard {
    fn drop(&mut self) {
        if self.live_count.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.zero_notify.notify_waiters();
        }
    }
}

pub(super) struct ChaosTransportFactory {
    queue: Arc<Mutex<VecDeque<ChaosBehavior>>>,
    pub(super) op_started: Arc<Notify>,
    healthy_advertise_rpc: bool,
    live_count: Arc<AtomicUsize>,
    zero_notify: Arc<Notify>,
}

impl ChaosTransportFactory {
    pub(super) fn new(
        behaviors: Vec<ChaosBehavior>,
        healthy_advertise_rpc: bool,
    ) -> (Arc<Self>, Arc<Notify>) {
        let op_started = Arc::new(Notify::new());
        let factory = Arc::new(Self {
            queue: Arc::new(Mutex::new(behaviors.into())),
            op_started: op_started.clone(),
            healthy_advertise_rpc,
            live_count: Arc::new(AtomicUsize::new(0)),
            zero_notify: Arc::new(Notify::new()),
        });
        (factory, op_started)
    }

    pub(super) fn live(&self) -> usize {
        self.live_count.load(Ordering::Acquire)
    }

    pub(super) async fn wait_until_zero_live(&self, context: &str) {
        for _ in 0..64 {
            if self.live() == 0 {
                return;
            }
            let notified = self.zero_notify.notified();
            if self.live() == 0 {
                return;
            }
            tokio::select! {
                _ = notified => {}
                _ = tokio::task::yield_now() => {}
            }
        }
        assert_eq!(
            self.live(),
            0,
            "[{context}] pairing invariant violated: leaked {} live transport(s)",
            self.live()
        );
    }
}

async fn write_frame(w: &mut tokio::io::DuplexStream, val: &serde_json::Value) {
    let _ = w.write_all(format!("{val}\n").as_bytes()).await;
    let _ = w.flush().await;
}

async fn write_rpc_ok(
    w: &mut tokio::io::DuplexStream,
    id: &Option<crate::acp::JsonRpcId>,
    result: serde_json::Value,
) {
    write_frame(w, &json!({ "jsonrpc": "2.0", "id": id, "result": result })).await;
}

async fn write_upd(w: &mut tokio::io::DuplexStream, update: serde_json::Value) {
    write_frame(
        w,
        &json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": { "sessionId": "acp-chaos-1", "update": update }
        }),
    )
    .await;
}

pub(super) async fn send_cmd(
    engine: &AcpdEngine,
    id: impl Into<String>,
    msg_type: &str,
    payload: serde_json::Value,
) {
    engine
        .handle_envelope(Envelope::new(id, msg_type, now_rfc3339(), payload))
        .await;
}

impl AgentTransportFactory for ChaosTransportFactory {
    fn connect<'a>(
        &'a self,
        _manifest: &'a ProviderManifest,
        _working_dir: &'a str,
        _env_overrides: &'a BTreeMap<String, String>,
    ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
        let behavior = self
            .queue
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(ChaosBehavior::Healthy {
                advertise_compact_rpc: self.healthy_advertise_rpc,
            });
        let op_started = self.op_started.clone();
        let guard = LiveTransportGuard::acquire(self.live_count.clone(), self.zero_notify.clone());

        Box::pin(async move {
            let (client_read, mut server_write) = tokio::io::duplex(32768);
            let (server_read, client_write) = tokio::io::duplex(32768);

            tokio::spawn(async move {
                let _guard = guard;
                let mut reader = BufReader::new(server_read);
                let mut line = String::new();
                let mut pending_cancel_id = None;
                let mut reactive_wakeup_triggered = false;
                let mut detached_prompt_id = None;
                let mut daemon_yield_started = false;
                let mut hung_initial_config = false;

                while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                    let frame: JsonRpcFrame = match serde_json::from_str(line.trim()) {
                        Ok(f) => f,
                        Err(_) => {
                            line.clear();
                            continue;
                        }
                    };
                    line.clear();

                    match frame.method.as_deref() {
                        Some("initialize") => {
                            let advertise_compact = matches!(
                                behavior,
                                ChaosBehavior::Healthy {
                                    advertise_compact_rpc: true
                                } | ChaosBehavior::HangOnCompactRpc { .. }
                                    | ChaosBehavior::DropPeer(DropPoint::CompactRpc)
                                    | ChaosBehavior::HangOnSessionSetup
                                    | ChaosBehavior::HangOnPromptTurn { .. }
                                    | ChaosBehavior::DropPeer(DropPoint::PromptTurn)
                                    | ChaosBehavior::DaemonYieldThenResolveDuringCompact
                                    | ChaosBehavior::CompactEmitsTerminalUpdateThenHangs
                            );
                            let load_session = matches!(behavior, ChaosBehavior::HangOnSessionLoad);
                            let mut session_caps = if advertise_compact {
                                json!({ "compact": { "method": "_polyglot/compact" } })
                            } else {
                                json!({})
                            };
                            if !load_session {
                                session_caps["resume"] = json!({});
                            }
                            write_rpc_ok(
                                &mut server_write,
                                &frame.id,
                                json!({
                                    "protocolVersion": 1,
                                    "agentCapabilities": { "loadSession": load_session, "sessionCapabilities": session_caps },
                                    "agentInfo": { "name": "ChaosMock", "version": "1.0.0" }
                                }),
                            )
                            .await;
                        }
                        Some("session/new") => match behavior {
                            ChaosBehavior::HangOnSessionSetup => {
                                op_started.notify_one();
                                let mut drain = String::new();
                                while reader.read_line(&mut drain).await.unwrap_or(0) > 0 {
                                    drain.clear();
                                }
                                break;
                            }
                            ChaosBehavior::DropPeer(DropPoint::SessionSetup) => {
                                op_started.notify_one();
                                return;
                            }
                            _ => {
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({
                                        "sessionId": "acp-chaos-1",
                                        "configOptions": [{
                                            "id": "model", "name": "Model", "category": "model", "type": "select", "currentValue": "m1",
                                            "options": [{ "value": "m1", "name": "Model 1" }, { "value": "m2", "name": "Model 2" }]
                                        }]
                                    }),
                                )
                                .await;
                            }
                        },
                        Some("session/resume") => {
                            let sid = frame
                                .params
                                .as_ref()
                                .and_then(|p| p.get("sessionId"))
                                .and_then(|v| v.as_str())
                                .unwrap_or("acp-chaos-1");
                            write_rpc_ok(&mut server_write, &frame.id, json!({ "sessionId": sid }))
                                .await;
                        }
                        Some("session/load") => {
                            if matches!(behavior, ChaosBehavior::HangOnSessionLoad) {
                                op_started.notify_one();
                                let mut drain = String::new();
                                while reader.read_line(&mut drain).await.unwrap_or(0) > 0 {
                                    drain.clear();
                                }
                                break;
                            } else {
                                write_rpc_ok(&mut server_write, &frame.id, json!({})).await;
                            }
                        }
                        Some("session/set_config_option") => {
                            let val = frame
                                .params
                                .as_ref()
                                .and_then(|p| p.get("value"))
                                .and_then(|v| v.as_str());
                            let should_hang = match behavior {
                                ChaosBehavior::HangOnConfigOption { target_value: None }
                                    if !hung_initial_config =>
                                {
                                    hung_initial_config = true;
                                    true
                                }
                                ChaosBehavior::HangOnConfigOption {
                                    target_value: Some(want),
                                } if val == Some(want) => true,
                                _ => false,
                            };
                            if should_hang {
                                op_started.notify_one();
                                continue;
                            }
                            write_rpc_ok(
                                &mut server_write,
                                &frame.id,
                                json!({
                                    "configOptions": [{
                                        "id": "model", "name": "Model", "category": "model", "type": "select", "currentValue": val.unwrap_or("m1"),
                                        "options": [{ "value": "m1", "name": "Model 1" }, { "value": "m2", "name": "Model 2" }]
                                    }]
                                }),
                            )
                            .await;
                        }
                        Some("_polyglot/compact") => match behavior {
                            ChaosBehavior::HangOnCompactRpc { ignore_cancel } => {
                                op_started.notify_one();
                                if !ignore_cancel {
                                    pending_cancel_id = frame.id;
                                }
                            }
                            ChaosBehavior::DropPeer(DropPoint::CompactRpc) => {
                                op_started.notify_one();
                                return;
                            }
                            ChaosBehavior::DaemonYieldThenResolveDuringCompact => {
                                op_started.notify_one();
                                if let Some(pid) = detached_prompt_id.take() {
                                    write_rpc_ok(
                                        &mut server_write,
                                        &Some(pid),
                                        json!({ "stopReason": "end_turn" }),
                                    )
                                    .await;
                                }
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({ "summary": "Compact finished safely." }),
                                )
                                .await;
                            }
                            ChaosBehavior::CompactEmitsTerminalUpdateThenHangs => {
                                write_upd(
                                    &mut server_write,
                                    json!({ "sessionUpdate": "compaction_update", "status": "completed", "summary": "Premature summary before hung RPC" }),
                                )
                                .await;
                                op_started.notify_one();
                            }
                            _ => {
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({ "summary": "Healthy native compaction summary." }),
                                )
                                .await;
                            }
                        },
                        Some("session/prompt") => {
                            let text = frame
                                .params
                                .as_ref()
                                .and_then(|p| p["prompt"].as_array())
                                .and_then(|arr| arr.first())
                                .and_then(|b| b["text"].as_str())
                                .unwrap_or("")
                                .to_string();

                            if text.starts_with("/compact") {
                                match behavior {
                                    ChaosBehavior::HangOnSlashCompact { ignore_cancel } => {
                                        op_started.notify_one();
                                        if !ignore_cancel {
                                            pending_cancel_id = frame.id;
                                        }
                                    }
                                    ChaosBehavior::DropPeer(DropPoint::SlashCompact) => {
                                        op_started.notify_one();
                                        return;
                                    }
                                    ChaosBehavior::SlashCompactRequestsPermissionThenHangs => {
                                        write_frame(
                                            &mut server_write,
                                            &json!({
                                                "jsonrpc": "2.0",
                                                "id": 881,
                                                "method": "session/request_permission",
                                                "params": {
                                                    "sessionId": "acp-chaos-1",
                                                    "toolCall": {
                                                        "toolCallId": "tc-compact-perm",
                                                        "title": "Allow /compact access",
                                                        "kind": "execute"
                                                    },
                                                    "options": [
                                                        { "optionId": "allow_once", "name": "Allow", "kind": "allow_once" }
                                                    ]
                                                }
                                            }),
                                        )
                                        .await;
                                        op_started.notify_one();
                                    }
                                    _ => {
                                        write_upd(
                                            &mut server_write,
                                            json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "Healthy slash compaction summary." } }),
                                        )
                                        .await;
                                        write_rpc_ok(
                                            &mut server_write,
                                            &frame.id,
                                            json!({ "stopReason": "end_turn" }),
                                        )
                                        .await;
                                    }
                                }
                                continue;
                            }

                            match behavior {
                                ChaosBehavior::HealthyWithActiveGoal => {
                                    write_upd(
                                        &mut server_write,
                                        json!({
                                            "sessionUpdate": "goal_update",
                                            "status": "active",
                                            "objective": "Autonomous overnight run"
                                        }),
                                    )
                                    .await;
                                    write_rpc_ok(
                                        &mut server_write,
                                        &frame.id,
                                        json!({ "stopReason": "end_turn" }),
                                    )
                                    .await;
                                }
                                ChaosBehavior::ErrorOnPrompt => {
                                    write_frame(
                                        &mut server_write,
                                        &json!({
                                            "jsonrpc": "2.0",
                                            "id": frame.id,
                                            "error": { "code": -32000, "message": "provider failure" }
                                        }),
                                    )
                                    .await;
                                }
                                ChaosBehavior::HangOnPermissionRequest => {
                                    write_frame(
                                        &mut server_write,
                                        &json!({
                                            "jsonrpc": "2.0",
                                            "id": 9901,
                                            "method": "session/request_permission",
                                            "params": {
                                                "sessionId": "acp-chaos-1",
                                                "toolCall": {
                                                    "toolCallId": "tc-perm-1",
                                                    "title": "Run tool",
                                                    "kind": "execute",
                                                    "status": "pending"
                                                },
                                                "options": [
                                                    { "optionId": "allow_once", "name": "Allow once", "kind": "allow_once" }
                                                ]
                                            }
                                        }),
                                    )
                                    .await;
                                    op_started.notify_one();
                                }
                                ChaosBehavior::HangOnPromptTurn {
                                    ignore_cancel,
                                    emit_tool,
                                } => {
                                    if emit_tool {
                                        write_upd(
                                            &mut server_write,
                                            json!({ "sessionUpdate": "tool_call", "toolCallId": "tc-hang-1", "title": "Hung tool", "kind": "execute", "status": "in_progress" }),
                                        )
                                        .await;
                                    }
                                    write_upd(
                                        &mut server_write,
                                        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "Streaming before hang..." } }),
                                    )
                                    .await;
                                    op_started.notify_one();
                                    if !ignore_cancel {
                                        pending_cancel_id = frame.id;
                                    }
                                }
                                ChaosBehavior::DropPeer(DropPoint::PromptTurn) => {
                                    write_upd(
                                        &mut server_write,
                                        json!({ "sessionUpdate": "tool_call", "toolCallId": "tc-eof-1", "title": "EOF tool", "kind": "execute", "status": "in_progress" }),
                                    )
                                    .await;
                                    op_started.notify_one();
                                    return;
                                }
                                ChaosBehavior::DropPeer(DropPoint::AfterPermissionRequest) => {
                                    write_frame(
                                        &mut server_write,
                                        &json!({
                                            "jsonrpc": "2.0", "id": 910, "method": "session/request_permission",
                                            "params": {
                                                "sessionId": "acp-chaos-1",
                                                "toolCall": { "toolCallId": "tc-perm-eof", "title": "Run shell", "kind": "execute" },
                                                "options": [{ "optionId": "allow_once", "name": "Allow", "kind": "allow_once" }]
                                            }
                                        }),
                                    )
                                    .await;
                                    op_started.notify_one();
                                    return;
                                }
                                ChaosBehavior::ReactiveDaemonWakeupWithFailedToolHang {
                                    ignore_cancel,
                                } if !reactive_wakeup_triggered => {
                                    reactive_wakeup_triggered = true;
                                    for upd in [
                                        json!({ "sessionUpdate": "tool_call", "toolCallId": "tc-daemon-bg", "title": "Start background server", "kind": "execute", "status": "in_progress", "rawInput": { "IsDaemon": true, "CommandLine": "serve" } }),
                                        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "tc-daemon-bg", "status": "completed" }),
                                        json!({ "sessionUpdate": "tool_call", "toolCallId": "tc-wakeup-fail", "title": "Wakeup tool", "kind": "execute", "status": "in_progress" }),
                                        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "tc-wakeup-fail", "status": "failed" }),
                                    ] {
                                        write_upd(&mut server_write, upd).await;
                                    }
                                    op_started.notify_one();
                                    if !ignore_cancel {
                                        pending_cancel_id = frame.id;
                                    }
                                }
                                ChaosBehavior::DaemonYieldThenResolveDuringCompact
                                    if !daemon_yield_started =>
                                {
                                    daemon_yield_started = true;
                                    detached_prompt_id = frame.id;
                                    for upd in [
                                        json!({ "sessionUpdate": "tool_call", "toolCallId": "tc-daemon-yield", "title": "Run schedule", "kind": "other", "status": "in_progress", "rawInput": { "DurationSeconds": 60, "Prompt": "resume task" } }),
                                        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "Scheduled background watcher." } }),
                                        json!({ "sessionUpdate": "usage_update", "used": 12000, "size": 1000000, "_meta": { "antigravity": { "turnUsage": { "inputTokens": 1000, "outputTokens": 100 } } } }),
                                    ] {
                                        write_upd(&mut server_write, upd).await;
                                    }
                                    op_started.notify_one();
                                }
                                _ => {
                                    write_upd(
                                        &mut server_write,
                                        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": format!("Reply: {text}") } }),
                                    )
                                    .await;
                                    write_rpc_ok(
                                        &mut server_write,
                                        &frame.id,
                                        json!({ "stopReason": "end_turn" }),
                                    )
                                    .await;
                                }
                            }
                        }
                        Some("session/cancel") => {
                            if let Some(pid) = pending_cancel_id.take() {
                                write_rpc_ok(
                                    &mut server_write,
                                    &Some(pid),
                                    json!({ "stopReason": "cancelled" }),
                                )
                                .await;
                            }
                        }
                        _ => {}
                    }
                }
            });

            let (peer, events) = JsonRpcPeer::spawn(client_read, client_write);
            Ok(ConnectedTransport {
                peer,
                events,
                child: None,
                stderr: None,
            })
        })
    }
}

async fn build_chaos_engine(
    behaviors: Vec<ChaosBehavior>,
    healthy_advertise_rpc: bool,
    timeouts: TimeoutBudget,
) -> (
    AcpdEngine,
    broadcast::Receiver<Envelope>,
    Arc<Notify>,
    Arc<ChaosTransportFactory>,
) {
    let manifest = load_provider_manifest_str(
        include_str!("../../../../../spec/providers/antigravity.yaml"),
        "antigravity.yaml",
    )
    .expect("load antigravity manifest");
    let (factory, op_started) = ChaosTransportFactory::new(behaviors, healthy_advertise_rpc);
    let runtime = RuntimeConfig {
        timeouts,
        ..RuntimeConfig::default()
    };
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            manifests: vec![manifest],
            coalesce_window_ms: 1,
            runtime,
            ..EngineConfig::default()
        },
        factory.clone(),
    )
    .await
    .expect("chaos engine");
    let rx = engine.subscribe_events();
    (engine, rx, op_started, factory)
}

pub(super) async fn shutdown_and_assert_paired(
    engine: &AcpdEngine,
    factory: &ChaosTransportFactory,
    context: &str,
) {
    engine.shutdown().await;
    factory.wait_until_zero_live(context).await;
    let tel = engine.resource_telemetry().await;
    assert_eq!(
        tel.live_mainline_count, 0,
        "[{context}] leaked live mainline"
    );
    assert_eq!(tel.live_branch_count, 0, "[{context}] leaked live branch");
    assert_eq!(
        tel.pending_approval_count, 0,
        "[{context}] leaked pending approval"
    );
    assert_eq!(tel.pending_hook_count, 0, "[{context}] leaked pending hook");
}

async fn create_session(engine: &AcpdEngine, session_id: &str) {
    send_cmd(
        engine,
        format!("create-{session_id}"),
        "session.create",
        json!({
            "sessionId": session_id,
            "agentId": "agy",
            "workspacePath": "/workspace/demo-app"
        }),
    )
    .await;
}

async fn wait_for_correlation(
    rx: &mut broadcast::Receiver<Envelope>,
    corr_id: &str,
    label: &str,
) -> Envelope {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match rx.recv().await {
                Ok(ev) if ev.correlation_id.as_deref() == Some(corr_id) => return ev,
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(err) => panic!("event stream closed waiting for {label}: {err}"),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for reply to {label}"))
}

async fn fetch_snapshot(
    engine: &AcpdEngine,
    rx: &mut broadcast::Receiver<Envelope>,
    session_id: &str,
    corr_id: &str,
) -> SessionSnapshotEvent {
    send_cmd(
        engine,
        corr_id,
        "session.subscribe",
        json!({ "sessionId": session_id }),
    )
    .await;
    let env = wait_for_correlation(rx, corr_id, &format!("snapshot:{corr_id}")).await;
    assert_eq!(env.message_type, "session.snapshot");
    serde_json::from_value(env.payload).expect("decode SessionSnapshotEvent")
}

/// Event-driven convergence wait (zero `time::sleep`): watches `session.delta` for terminal
/// `status_update` (`idle` / `error`) or checks current snapshot if already settled.
async fn wait_until_session_settled(
    engine: &AcpdEngine,
    rx: &mut broadcast::Receiver<Envelope>,
    session_id: &str,
    scenario: &str,
) -> SessionSnapshotEvent {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut probe_idx = 0u32;
    loop {
        probe_idx += 1;
        let snap = fetch_snapshot(
            engine,
            rx,
            session_id,
            &format!("settle-{scenario}-{probe_idx}"),
        )
        .await;
        let terminal = matches!(
            snap.header.status,
            SessionStatus::Idle | SessionStatus::Error
        );
        let compacting = snap
            .usage
            .as_ref()
            .is_some_and(|u| u.compaction_in_progress);
        if terminal && !compacting {
            return snap;
        }
        // Wait for the next relevant delta on this session rather than sleeping.
        loop {
            let ev = tokio::time::timeout_at(deadline, rx.recv())
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "LIVENESS VIOLATION [{scenario}]: session failed to settle within 2s \
                         (status={:?}, compacting={})",
                        snap.header.status, compacting
                    )
                })
                .expect("broadcast open");
            if ev.message_type == "session.delta"
                && ev.payload["sessionId"].as_str() == Some(session_id)
            {
                break;
            }
        }
    }
}

/// Core boundary-only liveness oracle: verifies bounded recovery, zero lingering active entries
/// or locks via `session.snapshot`, and full follow-up health (`config.set`, `session.update`,
/// `prompt.send` -> reply, and `session.compact`).
// Legacy test helper complexity (30/25); split during follow-up refactor.
#[allow(clippy::cognitive_complexity)]
async fn assert_session_recovers_and_accepts_followup(
    engine: &AcpdEngine,
    rx: &mut broadcast::Receiver<Envelope>,
    session_id: &str,
    scenario: &str,
) {
    let snap = wait_until_session_settled(engine, rx, session_id, scenario).await;
    assert!(
        !snap
            .usage
            .as_ref()
            .is_some_and(|u| u.compaction_in_progress),
        "LIVENESS VIOLATION [{scenario}]: compaction_in_progress remained true"
    );
    assert!(
        !snap.header.has_pending_permission,
        "LIVENESS VIOLATION [{scenario}]: has_pending_permission remained true"
    );
    assert!(
        snap.steer_phase == SteerPhase::Idle && snap.steer_buffer.is_empty(),
        "LIVENESS VIOLATION [{scenario}]: steer state remained active ({:?})",
        snap.steer_phase
    );
    for entry in &snap.entries {
        match entry {
            TranscriptEntry::Compaction { id, status, .. } => {
                assert_ne!(
                    *status,
                    CompactionStatus::InProgress,
                    "LIVENESS VIOLATION [{scenario}]: compaction {id} stuck in_progress"
                );
            }
            TranscriptEntry::ToolCall { id, status, .. } => {
                assert!(
                    !matches!(status, ToolCallStatus::Pending | ToolCallStatus::InProgress),
                    "LIVENESS VIOLATION [{scenario}]: tool_call {id} stuck in {status:?}"
                );
            }
            TranscriptEntry::AssistantMessage {
                id, is_streaming, ..
            } => {
                assert!(
                    !*is_streaming,
                    "LIVENESS VIOLATION [{scenario}]: assistant_message {id} stuck streaming"
                );
            }
            TranscriptEntry::Thought {
                id, completed_at, ..
            } => {
                assert!(
                    completed_at.is_some(),
                    "LIVENESS VIOLATION [{scenario}]: thought {id} missing completed_at"
                );
            }
            _ => {}
        }
    }

    // Mutating control commands MUST succeed (never rejected with session_busy / already_compacting).
    for (msg_type, corr, payload) in [
        (
            "session.config.set",
            format!("cfg-probe-{scenario}"),
            json!({ "sessionId": session_id, "configId": "model", "value": "m2" }),
        ),
        (
            "session.update",
            format!("upd-probe-{scenario}"),
            json!({ "sessionId": session_id, "title": format!("Recovered {scenario}") }),
        ),
    ] {
        send_cmd(engine, corr.clone(), msg_type, payload).await;
        let reply = wait_for_correlation(rx, &corr, &format!("{scenario}:{msg_type}")).await;
        assert_eq!(
            reply.message_type, "ack",
            "LIVENESS VIOLATION [{scenario}]: {msg_type} rejected after recovery: {reply:?}"
        );
    }

    // Fresh follow-up `prompt.send` MUST be accepted immediately and land an assistant reply.
    let prompt_corr = format!("prompt-probe-{scenario}");
    let probe_text = format!("probe after {scenario}");
    send_cmd(
        engine,
        prompt_corr.clone(),
        "prompt.send",
        json!({ "sessionId": session_id, "prompt": probe_text }),
    )
    .await;
    let prompt_reply =
        wait_for_correlation(rx, &prompt_corr, &format!("{scenario}:prompt.send")).await;
    assert_eq!(prompt_reply.message_type, "ack");
    assert_eq!(
        prompt_reply.payload["detail"],
        json!("accepted"),
        "LIVENESS VIOLATION [{scenario}]: follow-up prompt was NOT accepted immediately"
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let ev = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| {
                panic!("LIVENESS VIOLATION [{scenario}]: follow-up prompt did not complete")
            })
            .expect("broadcast open");
        if ev.message_type == "session.delta"
            && ev.payload["sessionId"].as_str() == Some(session_id)
            && ev.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|op| {
                    op["op"].as_str() == Some("status_update")
                        && op["status"].as_str() == Some("idle")
                })
            })
        {
            break;
        }
    }
    let post_prompt =
        fetch_snapshot(engine, rx, session_id, &format!("post-prompt-{scenario}")).await;
    assert!(
        post_prompt.entries.iter().any(|e| match e {
            TranscriptEntry::AssistantMessage {
                text, is_streaming, ..
            } => !*is_streaming && text.contains(&probe_text),
            _ => false,
        }),
        "LIVENESS VIOLATION [{scenario}]: follow-up assistant reply missing"
    );

    // Follow-up `session.compact` MUST also succeed cleanly and actually settle.
    let prior_completed_compactions = post_prompt
        .entries
        .iter()
        .filter(|e| {
            matches!(
                e,
                TranscriptEntry::Compaction {
                    status: CompactionStatus::Completed,
                    ..
                }
            )
        })
        .count();
    let cmp_corr = format!("compact-probe-{scenario}");
    send_cmd(
        engine,
        cmp_corr.clone(),
        "session.compact",
        json!({ "sessionId": session_id }),
    )
    .await;
    let cmp_reply =
        wait_for_correlation(rx, &cmp_corr, &format!("{scenario}:session.compact")).await;
    assert_eq!(
        cmp_reply.message_type, "ack",
        "LIVENESS VIOLATION [{scenario}]: follow-up session.compact rejected: {cmp_reply:?}"
    );
    let cmp_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut cmp_probe = 0u32;
    loop {
        cmp_probe += 1;
        let snap = fetch_snapshot(
            engine,
            rx,
            session_id,
            &format!("post-compact-{scenario}-{cmp_probe}"),
        )
        .await;
        let completed_now = snap
            .entries
            .iter()
            .filter(|e| {
                matches!(
                    e,
                    TranscriptEntry::Compaction {
                        status: CompactionStatus::Completed,
                        ..
                    }
                )
            })
            .count();
        let compacting = snap
            .usage
            .as_ref()
            .is_some_and(|u| u.compaction_in_progress);
        if completed_now > prior_completed_compactions
            && snap.header.status == SessionStatus::Idle
            && !compacting
        {
            break;
        }
        let _ = tokio::time::timeout_at(cmp_deadline, rx.recv())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "LIVENESS VIOLATION [{scenario}]: follow-up session.compact did not complete"
                )
            })
            .expect("broadcast open");
    }
}

/// Backbone 1: Bounded timeout & abrupt peer EOF fault matrix across compaction, setup,
/// initial config RPC, prompt turns, and permission requests.
#[tokio::test]
async fn chaos_matrix_timeout_and_peer_eof_unconditionally_recover() {
    let short_timeouts = TimeoutBudget {
        compaction: Some(Duration::from_millis(80)),
        session_setup: Duration::from_millis(80),
        cancel_grace: Duration::from_millis(40),
        control_rpc: Duration::from_millis(80),
        prompt_turn: Some(Duration::from_millis(100)),
        ..TimeoutBudget::default()
    };

    enum Trigger {
        Compact,
        Prompt,
        InitialConfigPrompt,
    }

    let cases = [
        (
            "compact_rpc_timeout",
            ChaosBehavior::HangOnCompactRpc {
                ignore_cancel: true,
            },
            true,
            Trigger::Compact,
        ),
        (
            "slash_compact_timeout",
            ChaosBehavior::HangOnSlashCompact {
                ignore_cancel: true,
            },
            false,
            Trigger::Compact,
        ),
        (
            "cold_setup_timeout",
            ChaosBehavior::HangOnSessionSetup,
            true,
            Trigger::Compact,
        ),
        (
            "prompt_turn_timeout",
            ChaosBehavior::HangOnPromptTurn {
                ignore_cancel: true,
                emit_tool: true,
            },
            true,
            Trigger::Prompt,
        ),
        (
            "initial_config_rpc_timeout",
            ChaosBehavior::HangOnConfigOption { target_value: None },
            true,
            Trigger::InitialConfigPrompt,
        ),
        (
            "slash_compact_permission_timeout",
            ChaosBehavior::SlashCompactRequestsPermissionThenHangs,
            false,
            Trigger::Compact,
        ),
        (
            "eof_during_setup",
            ChaosBehavior::DropPeer(DropPoint::SessionSetup),
            true,
            Trigger::Prompt,
        ),
        (
            "eof_mid_compact_rpc",
            ChaosBehavior::DropPeer(DropPoint::CompactRpc),
            true,
            Trigger::Compact,
        ),
        (
            "eof_mid_slash_compact",
            ChaosBehavior::DropPeer(DropPoint::SlashCompact),
            false,
            Trigger::Compact,
        ),
        (
            "eof_mid_prompt_turn",
            ChaosBehavior::DropPeer(DropPoint::PromptTurn),
            true,
            Trigger::Prompt,
        ),
        (
            "eof_after_permission_request",
            ChaosBehavior::DropPeer(DropPoint::AfterPermissionRequest),
            true,
            Trigger::Prompt,
        ),
    ];

    for (name, behavior, advertise_rpc, trigger) in cases {
        let (engine, mut rx, op_started, factory) =
            build_chaos_engine(vec![behavior], advertise_rpc, short_timeouts.clone()).await;
        let sid = format!("sess-{name}");
        match trigger {
            Trigger::InitialConfigPrompt => {
                send_cmd(
                    &engine,
                    format!("create-{sid}"),
                    "session.create",
                    json!({
                        "sessionId": sid,
                        "agentId": "agy",
                        "workspacePath": "/workspace/demo-app",
                        "modelId": "m2"
                    }),
                )
                .await;
                send_cmd(
                    &engine,
                    format!("trig-{name}"),
                    "prompt.send",
                    json!({ "sessionId": sid, "prompt": "cold start with model pref" }),
                )
                .await;
            }
            Trigger::Compact => {
                create_session(&engine, &sid).await;
                send_cmd(
                    &engine,
                    format!("trig-{name}"),
                    "session.compact",
                    json!({ "sessionId": sid }),
                )
                .await;
            }
            Trigger::Prompt => {
                create_session(&engine, &sid).await;
                send_cmd(
                    &engine,
                    format!("trig-{name}"),
                    "prompt.send",
                    json!({ "sessionId": sid, "prompt": "trigger fault" }),
                )
                .await;
            }
        }
        tokio::time::timeout(Duration::from_secs(2), op_started.notified())
            .await
            .unwrap_or_else(|_| panic!("op_started not signaled for {name}"));
        assert_session_recovers_and_accepts_followup(&engine, &mut rx, &sid, name).await;
        shutdown_and_assert_paired(&engine, &factory, name).await;
    }
}

/// Backbone 2: Explicit user `prompt.cancel` (including double-cancel, cold setup, `session/load`,
/// per-turn config override, reactive daemon wakeup, and premature terminal compaction update),
/// `force_interrupt` steer, and `session.disconnect(evict: false)` break every unresponsive hang
/// within `cancel_grace`.
#[tokio::test]
async fn chaos_matrix_cancel_force_steer_and_disconnect_break_every_hang() {
    let long_hang_short_cancel = TimeoutBudget {
        compaction: Some(Duration::from_secs(30)),
        session_setup: Duration::from_secs(30),
        cancel_grace: Duration::from_millis(50),
        control_rpc: Duration::from_secs(30),
        prompt_turn: Some(Duration::from_secs(30)),
        ..TimeoutBudget::default()
    };

    enum InterruptKind {
        Cancel,
        DoubleCancelThenDisconnect,
        ForceSteer,
        Disconnect,
    }

    let cases: Vec<(&str, ChaosBehavior, bool, bool, InterruptKind)> = vec![
        (
            "cancel_compact_rpc",
            ChaosBehavior::HangOnCompactRpc {
                ignore_cancel: true,
            },
            true,
            true,
            InterruptKind::Cancel,
        ),
        (
            "cancel_slash_compact",
            ChaosBehavior::HangOnSlashCompact {
                ignore_cancel: true,
            },
            false,
            true,
            InterruptKind::Cancel,
        ),
        (
            "cancel_cold_setup",
            ChaosBehavior::HangOnSessionSetup,
            true,
            true,
            InterruptKind::Cancel,
        ),
        (
            "cancel_prompt_double_disconnect",
            ChaosBehavior::HangOnPromptTurn {
                ignore_cancel: true,
                emit_tool: true,
            },
            true,
            false,
            InterruptKind::DoubleCancelThenDisconnect,
        ),
        (
            "cancel_reactive_daemon_wakeup",
            ChaosBehavior::ReactiveDaemonWakeupWithFailedToolHang {
                ignore_cancel: true,
            },
            true,
            false,
            InterruptKind::Cancel,
        ),
        (
            "cancel_per_turn_config_override",
            ChaosBehavior::HangOnConfigOption {
                target_value: Some("m2"),
            },
            true,
            false,
            InterruptKind::Cancel,
        ),
        (
            "cancel_terminal_compact_update_hung_rpc",
            ChaosBehavior::CompactEmitsTerminalUpdateThenHangs,
            true,
            true,
            InterruptKind::Cancel,
        ),
        (
            "force_steer_hung_compact",
            ChaosBehavior::HangOnCompactRpc {
                ignore_cancel: true,
            },
            true,
            true,
            InterruptKind::ForceSteer,
        ),
        (
            "force_steer_permission_compact",
            ChaosBehavior::SlashCompactRequestsPermissionThenHangs,
            false,
            true,
            InterruptKind::ForceSteer,
        ),
        (
            "force_steer_terminal_compact_hung_rpc",
            ChaosBehavior::CompactEmitsTerminalUpdateThenHangs,
            true,
            true,
            InterruptKind::ForceSteer,
        ),
        (
            "disconnect_hung_compact",
            ChaosBehavior::HangOnCompactRpc {
                ignore_cancel: true,
            },
            true,
            true,
            InterruptKind::Disconnect,
        ),
    ];

    for (name, behavior, advertise_rpc, is_compact, interrupt) in cases {
        let (engine, mut rx, op_started, factory) = build_chaos_engine(
            vec![behavior],
            advertise_rpc,
            long_hang_short_cancel.clone(),
        )
        .await;
        let sid = format!("sess-{name}");
        create_session(&engine, &sid).await;

        let notified = op_started.notified();
        if is_compact {
            send_cmd(
                &engine,
                format!("start-{name}"),
                "session.compact",
                json!({ "sessionId": sid }),
            )
            .await;
        } else if name == "cancel_per_turn_config_override" {
            send_cmd(
                &engine,
                format!("start-{name}"),
                "prompt.send",
                json!({
                    "sessionId": sid,
                    "prompt": "override model",
                    "configOverrides": { "model": "m2" }
                }),
            )
            .await;
        } else {
            send_cmd(
                &engine,
                format!("start-{name}"),
                "prompt.send",
                json!({ "sessionId": sid, "prompt": "hang now" }),
            )
            .await;
        }
        tokio::time::timeout(Duration::from_secs(2), notified)
            .await
            .unwrap_or_else(|_| panic!("op_started not signaled for {name}"));

        match interrupt {
            InterruptKind::Cancel => {
                send_cmd(
                    &engine,
                    format!("cancel-{name}"),
                    "prompt.cancel",
                    json!({ "sessionId": sid }),
                )
                .await;
            }
            InterruptKind::DoubleCancelThenDisconnect => {
                for idx in 1..=2 {
                    send_cmd(
                        &engine,
                        format!("cancel-{name}-{idx}"),
                        "prompt.cancel",
                        json!({ "sessionId": sid }),
                    )
                    .await;
                }
                send_cmd(
                    &engine,
                    format!("disc-{name}"),
                    "session.disconnect",
                    json!({ "sessionId": sid, "evict": false }),
                )
                .await;
            }
            InterruptKind::ForceSteer => {
                let steer_corr = format!("steer-{name}");
                send_cmd(
                    &engine,
                    steer_corr.clone(),
                    "prompt.send",
                    json!({
                        "sessionId": sid,
                        "prompt": format!("steered after {name}"),
                        "dispatchMode": "steer",
                        "forceInterrupt": true
                    }),
                )
                .await;
                let ack = wait_for_correlation(&mut rx, &steer_corr, name).await;
                assert_eq!(ack.message_type, "ack");
            }
            InterruptKind::Disconnect => {
                send_cmd(
                    &engine,
                    format!("disc-{name}"),
                    "session.disconnect",
                    json!({ "sessionId": sid, "evict": false }),
                )
                .await;
            }
        }

        assert_session_recovers_and_accepts_followup(&engine, &mut rx, &sid, name).await;
        shutdown_and_assert_paired(&engine, &factory, name).await;
    }

    // Cancel mid `session/load` during cold resume MUST never blackhole future chunks.
    let (engine, mut rx, op_started, factory) = build_chaos_engine(
        vec![ChaosBehavior::HangOnSessionLoad],
        true,
        long_hang_short_cancel,
    )
    .await;
    let sid = "sess-cancel-load";
    send_cmd(
        &engine,
        "hyd-load",
        "session.hydrate",
        json!({
            "sessionId": sid,
            "agentId": "agy",
            "workspacePath": "/workspace/demo-app",
            "title": "Cold Load",
            "providerAffinities": {
                "agy": {
                    "acpSessionId": "acp-cold-load-1",
                    "syncedEntryCount": 1
                }
            },
            "entries": []
        }),
    )
    .await;
    let notified = op_started.notified();
    send_cmd(
        &engine,
        "p-load",
        "prompt.send",
        json!({ "sessionId": sid, "prompt": "resume and run" }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), notified)
        .await
        .expect("session/load started");
    send_cmd(
        &engine,
        "c-load",
        "prompt.cancel",
        json!({ "sessionId": sid }),
    )
    .await;
    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "cancel_session_load")
        .await;
    shutdown_and_assert_paired(&engine, &factory, "cancel_session_load").await;
}

/// Backbone 3: Mid-turn compaction (`ScheduledCancelNow`) and detached background daemon waiter
/// racing with compaction NEVER deadlock, clobber compaction, or drop queued prompts.
#[tokio::test]
async fn chaos_compaction_mid_turn_and_detached_daemon_liveness() {
    let timeouts = TimeoutBudget {
        compaction: Some(Duration::from_secs(10)),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(50),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(10)),
        background_yield_debounce: Duration::from_millis(20),
        ..TimeoutBudget::default()
    };

    // 1. Mid-turn `session.compact` on a hung no-tools turn cancels and recovers cleanly.
    let (engine, mut rx, op_started, factory) = build_chaos_engine(
        vec![ChaosBehavior::HangOnPromptTurn {
            ignore_cancel: true,
            emit_tool: false,
        }],
        true,
        timeouts.clone(),
    )
    .await;
    let sid = "sess-midturn-compact";
    create_session(&engine, sid).await;
    let notified = op_started.notified();
    send_cmd(
        &engine,
        "p-mid",
        "prompt.send",
        json!({ "sessionId": sid, "prompt": "long streaming turn" }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), notified)
        .await
        .expect("mid-turn prompt started");
    send_cmd(
        &engine,
        "cmp-mid",
        "session.compact",
        json!({ "sessionId": sid }),
    )
    .await;
    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "midturn_compact_hang")
        .await;
    shutdown_and_assert_paired(&engine, &factory, "midturn_compact_hang").await;

    // 2. Detached daemon waiter resolving during compaction NEVER drops a prompt queued during
    //    compaction: the queued prompt MUST execute and land its reply after compaction settles.
    let (engine, mut rx, op_started, factory) = build_chaos_engine(
        vec![ChaosBehavior::DaemonYieldThenResolveDuringCompact],
        true,
        timeouts,
    )
    .await;
    let sid2 = "sess-daemon-compact";
    create_session(&engine, sid2).await;
    let notified = op_started.notified();
    send_cmd(
        &engine,
        "p-bg",
        "prompt.send",
        json!({ "sessionId": sid2, "prompt": "start bg daemon" }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), notified)
        .await
        .expect("daemon yield started");
    wait_until_session_settled(&engine, &mut rx, sid2, "daemon_yield_idle").await;

    let cmp_notified = op_started.notified();
    send_cmd(
        &engine,
        "cmp-bg",
        "session.compact",
        json!({ "sessionId": sid2 }),
    )
    .await;
    // Queue a prompt concurrently with compaction.
    send_cmd(
        &engine,
        "q-bg",
        "prompt.send",
        json!({ "sessionId": sid2, "prompt": "queued during daemon compact" }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), cmp_notified)
        .await
        .expect("compact started");
    // Wait until the queued prompt's reply lands cleanly.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let snap = fetch_snapshot(&engine, &mut rx, sid2, "check-daemon-q").await;
        if snap.header.status == SessionStatus::Idle
            && snap.queued_prompts.is_empty()
            && snap.entries.iter().any(|e| match e {
                TranscriptEntry::AssistantMessage { text, .. } => {
                    text.contains("queued during daemon compact")
                }
                _ => false,
            })
        {
            break;
        }
        let _ = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .expect("queued prompt during detached daemon compaction was dropped or wedged");
    }
    shutdown_and_assert_paired(&engine, &factory, "daemon_compact").await;
}

/// Backbone 4: Cold `session.hydrate` sanitization and `session.mainline.reset` connection
/// affinity detachment invariants (boundary-only).
#[tokio::test]
async fn cold_hydrate_and_mainline_reset_sanitization_invariants() {
    let (engine, mut rx, _, factory) =
        build_chaos_engine(vec![], true, TimeoutBudget::default()).await;
    let sid = "sess-cold-hydrate";
    send_cmd(
        &engine,
        "hyd-1",
        "session.hydrate",
        json!({
            "sessionId": sid,
            "agentId": "agy",
            "workspacePath": "/workspace/demo-app",
            "title": "Cold Restored",
            "status": "running",
            "entries": [
                {
                    "type": "user_prompt",
                    "id": "u-1",
                    "text": "hello",
                    "timestamp": "2026-12-20T00:00:00Z"
                },
                {
                    "type": "tool_call",
                    "id": "tc-stale",
                    "toolCallId": "tc-stale",
                    "title": "Stale tool",
                    "status": "in_progress",
                    "timestamp": "2026-12-20T00:00:01Z"
                },
                {
                    "type": "assistant_message",
                    "id": "a-stale",
                    "text": "partial",
                    "isStreaming": true,
                    "timestamp": "2026-12-20T00:00:02Z"
                },
                {
                    "type": "compaction",
                    "id": "cmp-stale",
                    "trigger": "manual",
                    "status": "in_progress",
                    "timestamp": "2026-12-20T00:00:03Z"
                }
            ]
        }),
    )
    .await;
    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "cold_hydrate").await;

    // Reset mainline back to `u-1` and verify subsequent prompt detaches stale conn cleanly.
    let reset_corr = "reset-1";
    send_cmd(
        &engine,
        reset_corr,
        "session.mainline.reset",
        json!({
            "sessionId": sid,
            "anchorEntryId": "u-1"
        }),
    )
    .await;
    let res = wait_for_correlation(&mut rx, reset_corr, "mainline.reset").await;
    assert_eq!(res.message_type, "session.mainline.reset.result");
    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_mainline_reset")
        .await;
    shutdown_and_assert_paired(&engine, &factory, "post_mainline_reset").await;
}
