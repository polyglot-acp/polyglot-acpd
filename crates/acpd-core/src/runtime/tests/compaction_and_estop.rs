//! Deterministic Backbone Suite for E-Stop Option B (`prompt.cancel` + Queued Prompts)
//! and Dual-Track Compaction × Provider Handoff Symmetry (`ADR 0004`).
//!
//! All tests synchronize strictly via `tokio::sync::Notify` / `oneshot` barriers and Hub Protocol
//! v1 boundary events (`session.subscribe`, `session.delta`, `ack`, `error`) — zero `time::sleep`
//! and zero private `engine.inner.*` state peeks.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{broadcast, oneshot, Notify};

use super::*;
use crate::acp::JsonRpcFrame;
use crate::config::RuntimeConfig;
use crate::hub::*;
use crate::provider::load_provider_manifest_str;

async fn recv_matching<F>(
    rx: &mut broadcast::Receiver<Envelope>,
    label: &str,
    mut pred: F,
) -> Envelope
where
    F: FnMut(&Envelope) -> bool,
{
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match rx.recv().await {
                Ok(env) if pred(&env) => return env,
                Ok(_) => continue,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(err) => panic!("outbound channel closed before {label}: {err}"),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for Hub Protocol envelope: {label}"))
}

async fn send_and_wait_ack(
    engine: &AcpdEngine,
    rx: &mut broadcast::Receiver<Envelope>,
    id: &str,
    msg_type: &str,
    payload: Value,
) -> Envelope {
    engine
        .handle_envelope(Envelope::new(id, msg_type, now_rfc3339(), payload))
        .await;
    recv_matching(rx, &format!("corr:{id}"), |e| {
        e.correlation_id.as_deref() == Some(id)
    })
    .await
}

async fn fetch_snapshot(
    engine: &AcpdEngine,
    rx: &mut broadcast::Receiver<Envelope>,
    corr_id: &str,
    session_id: &str,
) -> Value {
    let env = send_and_wait_ack(
        engine,
        rx,
        corr_id,
        "session.subscribe",
        json!({ "sessionId": session_id }),
    )
    .await;
    assert_eq!(env.message_type, "session.snapshot");
    env.payload
}

async fn wait_status_idle(rx: &mut broadcast::Receiver<Envelope>, session_id: &str, label: &str) {
    let _ = recv_matching(rx, label, |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == session_id
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter()
                    .any(|op| op["op"] == "status_update" && op["status"] == "idle")
            })
    })
    .await;
}

async fn write_frame(w: &mut tokio::io::DuplexStream, val: &Value) {
    let _ = w.write_all(format!("{val}\n").as_bytes()).await;
    let _ = w.flush().await;
}

async fn write_rpc_ok(w: &mut tokio::io::DuplexStream, id: &Value, result: Value) {
    write_frame(w, &json!({ "jsonrpc": "2.0", "id": id, "result": result })).await;
}

async fn write_session_update(w: &mut tokio::io::DuplexStream, sid: &str, update: Value) {
    write_frame(
        w,
        &json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": { "sessionId": sid, "update": update }
        }),
    )
    .await;
}

/// E-Stop Option B backbone:
/// Triggering `prompt.cancel` during an active turn MUST:
/// 1. Clear pending mid-turn `steer_buffer` (never leak into later queued prompts),
/// 2. Set `isQueuePaused = true` with `pauseReason = "cancelled"`,
/// 3. Preserve ALL queued prompts intact (including `createdAtMs`), never dropping/killing them,
/// 4. Support `prompt.queue.control` (`remove`, `resume`, `clear`) cleanly afterwards.
#[tokio::test]
async fn cancel_estop_preserves_and_pauses_queued_prompts_backbone() {
    let prompts_seen: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
    let turn_started = Arc::new(Notify::new());
    let hold_next_turn = Arc::new(AtomicBool::new(true));

    struct EStopMockFactory {
        prompts_seen: Arc<StdMutex<Vec<String>>>,
        turn_started: Arc<Notify>,
        hold_next_turn: Arc<AtomicBool>,
    }

    impl AgentTransportFactory for EStopMockFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let prompts_seen = Arc::clone(&self.prompts_seen);
            let turn_started = Arc::clone(&self.turn_started);
            let hold_next_turn = Arc::clone(&self.hold_next_turn);
            Box::pin(async move {
                let (client_read, agent_write) = tokio::io::duplex(64 * 1024);
                let (mut agent_read, client_write) = tokio::io::duplex(64 * 1024);
                let agent_write = Arc::new(tokio::sync::Mutex::new(agent_write));
                let cancel_tx: Arc<tokio::sync::Mutex<Option<oneshot::Sender<()>>>> =
                    Arc::new(tokio::sync::Mutex::new(None));

                tokio::spawn(async move {
                    let mut lines = BufReader::new(&mut agent_read).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        let Ok(frame) = serde_json::from_str::<JsonRpcFrame>(&line) else {
                            continue;
                        };
                        let id = frame.id.clone().map(|v| json!(v)).unwrap_or(json!(0));
                        match frame.method.as_deref() {
                            Some("initialize") => {
                                let mut w = agent_write.lock().await;
                                write_rpc_ok(
                                    &mut w,
                                    &id,
                                    json!({
                                        "protocolVersion": 1,
                                        "agentCapabilities": { "loadSession": false },
                                        "agentInfo": { "name": "mock-estop", "version": "1.0.0" }
                                    }),
                                )
                                .await;
                            }
                            Some("session/new") => {
                                let mut w = agent_write.lock().await;
                                write_rpc_ok(&mut w, &id, json!({ "sessionId": "acp-estop-1" }))
                                    .await;
                            }
                            Some("session/cancel") => {
                                if let Some(tx) = cancel_tx.lock().await.take() {
                                    let _ = tx.send(());
                                }
                            }
                            Some("session/prompt") => {
                                let text = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p["prompt"][0]["text"].as_str())
                                    .unwrap_or("")
                                    .to_string();
                                prompts_seen.lock().unwrap().push(text.clone());

                                if hold_next_turn.swap(false, Ordering::SeqCst) {
                                    let (tx, rx) = oneshot::channel();
                                    *cancel_tx.lock().await = Some(tx);
                                    let w = Arc::clone(&agent_write);
                                    let started = Arc::clone(&turn_started);
                                    tokio::spawn(async move {
                                        {
                                            let mut guard = w.lock().await;
                                            write_session_update(
                                                &mut guard,
                                                "acp-estop-1",
                                                json!({
                                                    "sessionUpdate": "tool_call",
                                                    "toolCallId": "tc-estop",
                                                    "title": "Long build",
                                                    "kind": "execute",
                                                    "status": "in_progress"
                                                }),
                                            )
                                            .await;
                                        }
                                        started.notify_one();
                                        let _ = rx.await;
                                        let mut guard = w.lock().await;
                                        write_rpc_ok(
                                            &mut guard,
                                            &id,
                                            json!({ "stopReason": "cancelled" }),
                                        )
                                        .await;
                                    });
                                } else {
                                    let mut w = agent_write.lock().await;
                                    write_session_update(
                                        &mut w,
                                        "acp-estop-1",
                                        json!({
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": format!("Executed: {text}") }
                                        }),
                                    )
                                    .await;
                                    write_rpc_ok(&mut w, &id, json!({ "stopReason": "end_turn" }))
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

    let manifest = load_provider_manifest_str(
        include_str!("../../../../../spec/providers/antigravity.yaml"),
        "antigravity.yaml",
    )
    .expect("load agy manifest");
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-estop".into(),
            node_name: "E-Stop Node".into(),
            manifests: vec![manifest],
            coalesce_window_ms: 0,
            ..EngineConfig::default()
        },
        Arc::new(EStopMockFactory {
            prompts_seen: Arc::clone(&prompts_seen),
            turn_started: Arc::clone(&turn_started),
            hold_next_turn: Arc::clone(&hold_next_turn),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    let ack = send_and_wait_ack(
        &engine,
        &mut rx,
        "c-estop",
        "session.create",
        json!({ "sessionId": "sess-estop", "workspacePath": "/workspace/demo-app", "agentId": "agy" }),
    )
    .await;
    assert_eq!(ack.message_type, "ack");

    // Start blocking turn 1, then stage a mid-turn steer + two FIFO queued prompts.
    let p1 = send_and_wait_ack(
        &engine,
        &mut rx,
        "p-1",
        "prompt.send",
        json!({ "sessionId": "sess-estop", "prompt": "Long running task" }),
    )
    .await;
    assert_eq!(p1.message_type, "ack");
    tokio::time::timeout(Duration::from_secs(3), turn_started.notified())
        .await
        .expect("turn 1 started");

    let steer_ack = send_and_wait_ack(
        &engine,
        &mut rx,
        "steer-1",
        "prompt.send",
        json!({
            "sessionId": "sess-estop",
            "prompt": "Ephemeral steer should drop on cancel",
            "dispatchMode": "steer"
        }),
    )
    .await;
    assert_eq!(steer_ack.message_type, "ack");

    for (cid, text) in [("q-1", "Queued task A"), ("q-2", "Queued task B")] {
        let q_ack = send_and_wait_ack(
            &engine,
            &mut rx,
            cid,
            "prompt.send",
            json!({ "sessionId": "sess-estop", "prompt": text }),
        )
        .await;
        assert_eq!(q_ack.message_type, "ack");
        assert_eq!(q_ack.payload["detail"], "queued");
    }

    let before_cancel = fetch_snapshot(&engine, &mut rx, "snap-before", "sess-estop").await;
    assert_eq!(before_cancel["header"]["status"], "running");
    assert_eq!(before_cancel["isQueuePaused"], false);
    let queued_before = before_cancel["queuedPrompts"].as_array().unwrap();
    assert_eq!(queued_before.len(), 2);
    assert!(queued_before[0]["createdAtMs"].as_u64().is_some());
    let q_id_a = queued_before[0]["id"].as_str().unwrap().to_string();

    // Trigger E-Stop (`prompt.cancel`): settle Idle, pause queue ("cancelled"), clear steer, preserve BOTH queued prompts.
    let cancel_ack = send_and_wait_ack(
        &engine,
        &mut rx,
        "cancel-1",
        "prompt.cancel",
        json!({ "sessionId": "sess-estop" }),
    )
    .await;
    assert_eq!(cancel_ack.message_type, "ack");
    wait_status_idle(&mut rx, "sess-estop", "estop-cancel-1-idle").await;

    let after_cancel = fetch_snapshot(&engine, &mut rx, "snap-after", "sess-estop").await;
    assert_eq!(after_cancel["header"]["status"], "idle");
    assert_eq!(after_cancel["isQueuePaused"], true);
    assert_eq!(after_cancel["queuePauseReason"], "cancelled");
    let queued_after: Vec<&str> = after_cancel["queuedPrompts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|q| q["text"].as_str().unwrap())
        .collect();
    assert_eq!(queued_after, vec!["Queued task A", "Queued task B"]);
    assert_eq!(prompts_seen.lock().unwrap().len(), 1);

    // `remove` drops only Task A while staying paused; `resume` dispatches Task B cleanly (no leaked steer).
    let rm_ack = send_and_wait_ack(
        &engine,
        &mut rx,
        "q-rm",
        "prompt.queue.control",
        json!({ "sessionId": "sess-estop", "action": "remove", "itemId": q_id_a }),
    )
    .await;
    assert_eq!(rm_ack.message_type, "ack");
    let after_rm = fetch_snapshot(&engine, &mut rx, "snap-rm", "sess-estop").await;
    assert_eq!(after_rm["isQueuePaused"], true);
    assert_eq!(after_rm["queuedPrompts"].as_array().unwrap().len(), 1);
    assert_eq!(after_rm["queuedPrompts"][0]["text"], "Queued task B");

    let resume_ack = send_and_wait_ack(
        &engine,
        &mut rx,
        "q-resume",
        "prompt.queue.control",
        json!({ "sessionId": "sess-estop", "action": "resume" }),
    )
    .await;
    assert_eq!(resume_ack.message_type, "ack");
    wait_status_idle(&mut rx, "sess-estop", "estop-resume-idle").await;

    let after_resume = fetch_snapshot(&engine, &mut rx, "snap-resumed", "sess-estop").await;
    assert!(!after_resume["isQueuePaused"].as_bool().unwrap_or(false));
    assert!(after_resume["queuedPrompts"]
        .as_array()
        .map_or(true, Vec::is_empty));
    assert!(after_resume["entries"].as_array().unwrap().iter().any(|e| {
        e["type"] == "assistant_message"
            && e["text"]
                .as_str()
                .is_some_and(|t| t.contains("Executed: Queued task B"))
    }));
    assert_eq!(
        prompts_seen.lock().unwrap().as_slice(),
        &["Long running task", "Queued task B"]
    );

    // Second E-Stop + `clear` removes paused queued items and resets pause state cleanly.
    hold_next_turn.store(true, Ordering::SeqCst);
    let _ = send_and_wait_ack(
        &engine,
        &mut rx,
        "p-3",
        "prompt.send",
        json!({ "sessionId": "sess-estop", "prompt": "Second blocking turn" }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(3), turn_started.notified())
        .await
        .expect("turn 3 started");
    let _ = send_and_wait_ack(
        &engine,
        &mut rx,
        "q-3",
        "prompt.send",
        json!({ "sessionId": "sess-estop", "prompt": "Queued task C" }),
    )
    .await;
    let _ = send_and_wait_ack(
        &engine,
        &mut rx,
        "cancel-2",
        "prompt.cancel",
        json!({ "sessionId": "sess-estop" }),
    )
    .await;
    wait_status_idle(&mut rx, "sess-estop", "estop-cancel-2-idle").await;

    let clear_ack = send_and_wait_ack(
        &engine,
        &mut rx,
        "q-clear",
        "prompt.queue.control",
        json!({ "sessionId": "sess-estop", "action": "clear" }),
    )
    .await;
    assert_eq!(clear_ack.message_type, "ack");
    let final_snap = fetch_snapshot(&engine, &mut rx, "snap-final", "sess-estop").await;
    assert!(final_snap["queuedPrompts"]
        .as_array()
        .map_or(true, Vec::is_empty));
    assert!(!final_snap["isQueuePaused"].as_bool().unwrap_or(false));
}

/// Unified Dual-Track Compaction × Provider Handoff (`agy -> compact -> codex -> agy`) backbone:
/// 1. Track 1 native env passthrough (`AGY_CLI_AUTO_COMPACT_OVERRIDE`), ACP compaction capability
///    opt-in, and `node.register` descriptor metadata.
/// 2. Track 2 post-turn auto-compact via `/compact` fallback: 90% cache hit computation, zero
///    leaked orphan `AssistantMessage` / `Thought`, and summary captured inside `Compaction`.
/// 3. Idle `session.update` policy update & cold-session `session.disconnect -> session.compact`.
/// 4. Provider handoff `agy -> codex` with native `session/compact` RPC, mid-turn `usage_update`
///    before `tool_call` deferring cancel until the tool boundary, silent auto-continuation,
///    same-provider follow-up without bogus handoff tags, and symmetric return `codex -> agy`.
#[tokio::test]
async fn dual_track_compaction_and_handoff_symmetry_backbone() {
    let agy_env: Arc<StdMutex<BTreeMap<String, String>>> = Arc::new(StdMutex::new(BTreeMap::new()));
    let agy_caps: Arc<StdMutex<Option<Value>>> = Arc::new(StdMutex::new(None));
    let recorded_prompts: Arc<StdMutex<Vec<(String, String)>>> =
        Arc::new(StdMutex::new(Vec::new()));
    let codex_compact_calls = Arc::new(AtomicUsize::new(0));
    let codex_cancel_before_tool = Arc::new(AtomicBool::new(false));
    let tool_started = Arc::new(Notify::new());
    let finish_tool = Arc::new(Notify::new());
    let agy_turn_counter = Arc::new(AtomicUsize::new(0));
    let codex_turn_counter = Arc::new(AtomicUsize::new(0));

    struct DualTrackFactory {
        agy_env: Arc<StdMutex<BTreeMap<String, String>>>,
        agy_caps: Arc<StdMutex<Option<Value>>>,
        recorded_prompts: Arc<StdMutex<Vec<(String, String)>>>,
        codex_compact_calls: Arc<AtomicUsize>,
        codex_cancel_before_tool: Arc<AtomicBool>,
        tool_started: Arc<Notify>,
        finish_tool: Arc<Notify>,
        agy_turn_counter: Arc<AtomicUsize>,
        codex_turn_counter: Arc<AtomicUsize>,
    }

    impl AgentTransportFactory for DualTrackFactory {
        fn connect<'a>(
            &'a self,
            manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let provider = manifest.id.clone();
            if provider == "agy" && !env_overrides.is_empty() {
                *self.agy_env.lock().unwrap() = env_overrides.clone();
            }
            let agy_caps = Arc::clone(&self.agy_caps);
            let recorded_prompts = Arc::clone(&self.recorded_prompts);
            let codex_compact_calls = Arc::clone(&self.codex_compact_calls);
            let codex_cancel_before_tool = Arc::clone(&self.codex_cancel_before_tool);
            let tool_started = Arc::clone(&self.tool_started);
            let finish_tool = Arc::clone(&self.finish_tool);
            let agy_turn_counter = Arc::clone(&self.agy_turn_counter);
            let codex_turn_counter = Arc::clone(&self.codex_turn_counter);

            Box::pin(async move {
                let (client_read, agent_write) = tokio::io::duplex(64 * 1024);
                let (mut agent_read, client_write) = tokio::io::duplex(64 * 1024);
                let agent_write = Arc::new(tokio::sync::Mutex::new(agent_write));
                let tool_done = Arc::new(AtomicBool::new(false));
                let cancel_tx: Arc<tokio::sync::Mutex<Option<oneshot::Sender<()>>>> =
                    Arc::new(tokio::sync::Mutex::new(None));

                tokio::spawn(async move {
                    let mut lines = BufReader::new(&mut agent_read).lines();
                    let sid = format!("acp-{provider}-1");
                    while let Ok(Some(line)) = lines.next_line().await {
                        let Ok(frame) = serde_json::from_str::<JsonRpcFrame>(&line) else {
                            continue;
                        };
                        let id = frame.id.clone().map(|v| json!(v)).unwrap_or(json!(0));
                        match frame.method.as_deref() {
                            Some("initialize") => {
                                if provider == "agy" {
                                    *agy_caps.lock().unwrap() = frame
                                        .params
                                        .as_ref()
                                        .and_then(|p| p.get("clientCapabilities"))
                                        .cloned();
                                }
                                let agent_caps = if provider == "codex" {
                                    json!({ "loadSession": false, "sessionCapabilities": { "compact": {} } })
                                } else {
                                    json!({ "loadSession": false })
                                };
                                let mut w = agent_write.lock().await;
                                write_rpc_ok(
                                    &mut w,
                                    &id,
                                    json!({
                                        "protocolVersion": 1,
                                        "agentCapabilities": agent_caps,
                                        "agentInfo": { "name": provider, "version": "1.0.0" }
                                    }),
                                )
                                .await;
                            }
                            Some("session/new") => {
                                let mut w = agent_write.lock().await;
                                write_rpc_ok(&mut w, &id, json!({ "sessionId": sid })).await;
                            }
                            Some("session/cancel") => {
                                if provider == "codex" && !tool_done.load(Ordering::SeqCst) {
                                    codex_cancel_before_tool.store(true, Ordering::SeqCst);
                                }
                                if let Some(tx) = cancel_tx.lock().await.take() {
                                    let _ = tx.send(());
                                }
                            }
                            Some("session/compact") => {
                                codex_compact_calls.fetch_add(1, Ordering::SeqCst);
                                let mut w = agent_write.lock().await;
                                write_session_update(
                                    &mut w,
                                    &sid,
                                    json!({ "sessionUpdate": "usage_update", "used": 36000, "size": 1048576 }),
                                )
                                .await;
                                write_rpc_ok(
                                    &mut w,
                                    &id,
                                    json!({ "summary": "Codex native compaction summary." }),
                                )
                                .await;
                            }
                            Some("session/prompt") => {
                                let text = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p["prompt"].as_array())
                                    .map(|blocks| {
                                        blocks
                                            .iter()
                                            .filter_map(|b| b.get("text").and_then(Value::as_str))
                                            .collect::<Vec<_>>()
                                            .join("\n")
                                    })
                                    .unwrap_or_default();
                                recorded_prompts
                                    .lock()
                                    .unwrap()
                                    .push((provider.clone(), text.clone()));

                                if provider == "agy" && text.starts_with("/compact") {
                                    let mut w = agent_write.lock().await;
                                    for upd in [
                                        json!({ "sessionUpdate": "agent_thought_chunk", "content": { "type": "text", "text": "Summarizing context..." } }),
                                        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "Compacted AGY summary." } }),
                                        json!({ "sessionUpdate": "usage_update", "used": 32000, "size": 1048576 }),
                                    ] {
                                        write_session_update(&mut w, &sid, upd).await;
                                    }
                                    write_rpc_ok(&mut w, &id, json!({ "stopReason": "end_turn" }))
                                        .await;
                                } else if provider == "agy" {
                                    let turn = agy_turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
                                    let mut w = agent_write.lock().await;
                                    let reply = if turn == 1 {
                                        "Heavy AGY analysis."
                                    } else {
                                        "Returned to AGY cleanly."
                                    };
                                    write_session_update(
                                        &mut w,
                                        &sid,
                                        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": reply } }),
                                    )
                                    .await;
                                    if turn == 1 {
                                        write_session_update(
                                            &mut w,
                                            &sid,
                                            json!({ "sessionUpdate": "usage_update", "used": 215000, "size": 1048576 }),
                                        )
                                        .await;
                                        write_rpc_ok(
                                            &mut w,
                                            &id,
                                            json!({
                                                "stopReason": "end_turn",
                                                "usage": {
                                                    "inputTokens": 20000, "cachedReadTokens": 180000,
                                                    "cachedWriteTokens": 0, "outputTokens": 150,
                                                    "thoughtTokens": 50, "totalTokens": 200150
                                                }
                                            }),
                                        )
                                        .await;
                                    } else {
                                        write_rpc_ok(
                                            &mut w,
                                            &id,
                                            json!({ "stopReason": "end_turn" }),
                                        )
                                        .await;
                                    }
                                } else {
                                    let turn =
                                        codex_turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
                                    if turn == 1 {
                                        let (tx, rx) = oneshot::channel();
                                        *cancel_tx.lock().await = Some(tx);
                                        let w = Arc::clone(&agent_write);
                                        let started = Arc::clone(&tool_started);
                                        let finish = Arc::clone(&finish_tool);
                                        let done_flag = Arc::clone(&tool_done);
                                        let sid_c = sid.clone();
                                        tokio::spawn(async move {
                                            for upd in [
                                                json!({ "sessionUpdate": "usage_update", "used": 165000, "size": 1048576 }),
                                                json!({ "sessionUpdate": "tool_call", "toolCallId": "tc-codex-boundary", "title": "Run cargo check", "kind": "execute", "status": "in_progress" }),
                                            ] {
                                                let mut guard = w.lock().await;
                                                write_session_update(&mut guard, &sid_c, upd).await;
                                            }
                                            started.notify_one();
                                            finish.notified().await;
                                            done_flag.store(true, Ordering::SeqCst);
                                            {
                                                let mut guard = w.lock().await;
                                                write_session_update(
                                                    &mut guard,
                                                    &sid_c,
                                                    json!({ "sessionUpdate": "tool_call_update", "toolCallId": "tc-codex-boundary", "status": "completed" }),
                                                )
                                                .await;
                                            }
                                            let _ = rx.await;
                                            let mut guard = w.lock().await;
                                            write_rpc_ok(
                                                &mut guard,
                                                &id,
                                                json!({ "stopReason": "cancelled" }),
                                            )
                                            .await;
                                        });
                                    } else {
                                        let reply = if turn == 2 {
                                            "Codex auto-continued cleanly."
                                        } else {
                                            "Codex same-provider follow-up."
                                        };
                                        let mut w = agent_write.lock().await;
                                        write_session_update(
                                            &mut w,
                                            &sid,
                                            json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": reply } }),
                                        )
                                        .await;
                                        write_rpc_ok(
                                            &mut w,
                                            &id,
                                            json!({ "stopReason": "end_turn" }),
                                        )
                                        .await;
                                    }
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

    let agy_manifest = load_provider_manifest_str(
        include_str!("../../../../../spec/providers/antigravity.yaml"),
        "antigravity.yaml",
    )
    .expect("load agy manifest");
    let codex_manifest = load_provider_manifest_str(
        include_str!("../../../../../spec/providers/codex.yaml"),
        "codex.yaml",
    )
    .expect("load codex manifest");

    let mut runtime = RuntimeConfig::default();
    runtime.timeouts.mid_turn_auto_compact_grace = Duration::from_millis(50);

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-compact-sym".into(),
            node_name: "Compaction Symmetry Node".into(),
            manifests: vec![agy_manifest, codex_manifest],
            coalesce_window_ms: 0,
            runtime,
            ..EngineConfig::default()
        },
        Arc::new(DualTrackFactory {
            agy_env: Arc::clone(&agy_env),
            agy_caps: Arc::clone(&agy_caps),
            recorded_prompts: Arc::clone(&recorded_prompts),
            codex_compact_calls: Arc::clone(&codex_compact_calls),
            codex_cancel_before_tool: Arc::clone(&codex_cancel_before_tool),
            tool_started: Arc::clone(&tool_started),
            finish_tool: Arc::clone(&finish_tool),
            agy_turn_counter: Arc::clone(&agy_turn_counter),
            codex_turn_counter: Arc::clone(&codex_turn_counter),
        }),
    )
    .await
    .expect("engine");

    // 1. Provider descriptor advertises native compaction env metadata.
    let reg = engine.build_node_register_envelope().await;
    let agy_desc = reg.payload["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["id"] == "agy")
        .expect("agy descriptor");
    assert_eq!(
        agy_desc["nativeAutoCompactEnvVar"],
        json!("AGY_CLI_AUTO_COMPACT_OVERRIDE")
    );
    assert_eq!(agy_desc["nativeAutoCompactSupportsPercent"], json!(true));

    let mut rx = engine.subscribe_events();
    let _ = send_and_wait_ack(
        &engine,
        &mut rx,
        "c-sym",
        "session.create",
        json!({
            "sessionId": "sess-sym",
            "workspacePath": "/workspace/demo-app",
            "agentId": "agy",
            "compactionPolicy": { "postTurnAutoCompact": true, "budgetTokens": 200000, "forwardNativeEnv": true }
        }),
    )
    .await;

    // 2. Track 1 env + Track 2 post-turn `/compact` auto-compact + 90% cache hit + zero orphans.
    let _ = send_and_wait_ack(
        &engine,
        &mut rx,
        "p-agy-1",
        "prompt.send",
        json!({ "sessionId": "sess-sym", "prompt": "Analyze architecture" }),
    )
    .await;
    let _ = recv_matching(&mut rx, "agy-auto-compact-completed", |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == "sess-sym"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|op| {
                    op["op"] == "entry_update"
                        && op["entry"]["type"] == "compaction"
                        && op["entry"]["status"] == "completed"
                })
            })
    })
    .await;

    assert_eq!(
        agy_env
            .lock()
            .unwrap()
            .get("AGY_CLI_AUTO_COMPACT_OVERRIDE")
            .map(String::as_str),
        Some("200000")
    );
    assert!(agy_caps
        .lock()
        .unwrap()
        .as_ref()
        .and_then(|c| c.get("session"))
        .and_then(|s| s.get("compaction"))
        .is_some());

    let snap_after_agy = fetch_snapshot(&engine, &mut rx, "snap-agy", "sess-sym").await;
    assert_eq!(snap_after_agy["usage"]["contextUsed"], 32_000);
    let cache_hit = snap_after_agy["usage"]["lastTurnCacheHitRatio"]
        .as_f64()
        .expect("lastTurnCacheHitRatio computed");
    assert!((cache_hit - 0.90).abs() < 0.02);
    let entries = snap_after_agy["entries"].as_array().unwrap();
    assert_eq!(
        entries
            .iter()
            .filter(|e| e["type"] == "assistant_message")
            .count(),
        1
    );
    assert_eq!(entries.iter().filter(|e| e["type"] == "thought").count(), 0);
    assert!(entries.iter().any(|e| {
        e["type"] == "compaction"
            && e["status"] == "completed"
            && e["summary"] == "Compacted AGY summary."
    }));

    // 3. Idle policy update + cold-session `session.disconnect -> session.compact` settles Idle.
    let upd = send_and_wait_ack(
        &engine,
        &mut rx,
        "upd-sym",
        "session.update",
        json!({
            "sessionId": "sess-sym",
            "compactionPolicy": { "postTurnAutoCompact": true, "budgetTokens": 150000, "forwardNativeEnv": true }
        }),
    )
    .await;
    assert_eq!(upd.message_type, "ack");

    let _ = send_and_wait_ack(
        &engine,
        &mut rx,
        "disc-sym",
        "session.disconnect",
        json!({ "sessionId": "sess-sym" }),
    )
    .await;
    let _ = send_and_wait_ack(
        &engine,
        &mut rx,
        "cmp-cold",
        "session.compact",
        json!({ "sessionId": "sess-sym" }),
    )
    .await;
    let _ = recv_matching(&mut rx, "cold-compact-completed", |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == "sess-sym"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|op| {
                    op["op"] == "entry_update"
                        && op["entry"]["type"] == "compaction"
                        && op["entry"]["status"] == "completed"
                })
            })
    })
    .await;

    // 4. Handoff `agy -> codex` with native `session/compact` + deferred tool-boundary cancel.
    let sw_codex = send_and_wait_ack(
        &engine,
        &mut rx,
        "sw-codex",
        "session.switch_provider",
        json!({ "sessionId": "sess-sym", "targetAgentId": "codex" }),
    )
    .await;
    assert_eq!(sw_codex.message_type, "ack");

    let _ = send_and_wait_ack(
        &engine,
        &mut rx,
        "p-codex-1",
        "prompt.send",
        json!({ "sessionId": "sess-sym", "prompt": "Continue on codex" }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(3), tool_started.notified())
        .await
        .expect("codex foreground tool started");
    let _ = recv_matching(&mut rx, "codex-tool-call-delta", |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == "sess-sym"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter()
                    .any(|op| op["op"] == "entry_append" && op["entry"]["type"] == "tool_call")
            })
    })
    .await;
    assert!(!codex_cancel_before_tool.load(Ordering::SeqCst));
    finish_tool.notify_one();

    let _ = recv_matching(&mut rx, "codex-auto-continue-reply", |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == "sess-sym"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|op| {
                    (op["op"] == "entry_append"
                        && op["entry"]["text"]
                            .as_str()
                            .is_some_and(|t| t.contains("Codex auto-continued cleanly.")))
                        || (op["op"] == "text_append"
                            && op["delta"]
                                .as_str()
                                .is_some_and(|t| t.contains("Codex auto-continued cleanly.")))
                })
            })
    })
    .await;
    wait_status_idle(&mut rx, "sess-sym", "codex-auto-continue-idle").await;
    assert!(!codex_cancel_before_tool.load(Ordering::SeqCst));
    assert_eq!(codex_compact_calls.load(Ordering::SeqCst), 1);

    // Same-provider follow-up on `codex` must NOT inject bogus handoff tags.
    let _ = send_and_wait_ack(
        &engine,
        &mut rx,
        "p-codex-2",
        "prompt.send",
        json!({ "sessionId": "sess-sym", "prompt": "Plain codex follow-up" }),
    )
    .await;
    wait_status_idle(&mut rx, "sess-sym", "codex-followup-idle").await;

    // 5. Symmetric return handoff `codex -> agy`.
    let sw_agy = send_and_wait_ack(
        &engine,
        &mut rx,
        "sw-agy",
        "session.switch_provider",
        json!({ "sessionId": "sess-sym", "targetAgentId": "agy" }),
    )
    .await;
    assert_eq!(sw_agy.message_type, "ack");
    let _ = send_and_wait_ack(
        &engine,
        &mut rx,
        "p-agy-return",
        "prompt.send",
        json!({ "sessionId": "sess-sym", "prompt": "Back on AGY" }),
    )
    .await;
    wait_status_idle(&mut rx, "sess-sym", "agy-return-idle").await;

    let final_snap = fetch_snapshot(&engine, &mut rx, "snap-sym-final", "sess-sym").await;
    assert_eq!(final_snap["header"]["agentId"], "agy");
    assert_eq!(final_snap["header"]["status"], "idle");
    assert!(final_snap["entries"].as_array().unwrap().iter().any(|e| {
        e["type"] == "assistant_message"
            && e["text"]
                .as_str()
                .is_some_and(|t| t.contains("Returned to AGY cleanly."))
    }));

    let prompts = recorded_prompts.lock().unwrap();
    let codex_prompts: Vec<&str> = prompts
        .iter()
        .filter(|(p, _)| p == "codex")
        .map(|(_, t)| t.as_str())
        .collect();
    assert!(
        codex_prompts[0].contains("<polyglot_handoff_context>")
            && codex_prompts[0].contains("Continue on codex")
    );
    assert_eq!(*codex_prompts.last().unwrap(), "Plain codex follow-up");
    assert!(prompts
        .iter()
        .rev()
        .find(|(p, _)| p == "agy")
        .is_some_and(|(_, t)| t.contains("Back on AGY")));
}
