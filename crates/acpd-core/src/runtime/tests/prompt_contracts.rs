//! Deterministic characterization contract suite for `runtime/prompt.rs` (T1–T10).
//!
//! Every test synchronizes strictly via `tokio::sync::{Notify, oneshot}` barriers, paused Tokio
//! virtual time (`start_paused = true` where watchdog deadlines are exercised), and Hub Protocol
//! v1 boundary events (`session.subscribe`, `session.delta`, `ack`, `error`, `approval.requested`,
//! `host.hook.invoke`, `orchestration.child_completed`, `orchestration.send_to_session.result`).
//!
//! Design invariants:
//! - Zero wall-clock `tokio::time::sleep` calls.
//! - Zero private `engine.inner.*` state peeks and zero direct spawning of internal functions
//!   (`execute_session_compaction`, `run_prompt_turn`, `force_settle_cancelled_if_unchanged`).
//! - External black-box fault injection for RAII `TurnGuard` / `CompactionGuard` panics and stale
//!   cancel watchdogs.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{broadcast, oneshot, Notify};

use super::prompt::build_blocks_from_attachments;
use super::*;
use crate::acp::{CompactionStatus, ContentBlock, JsonRpcFrame};
use crate::config::{HostPolicy, RuntimeConfig, RuntimeLimits};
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
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(err) => panic!("outbound channel closed while awaiting {label}: {err}"),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out awaiting Hub Protocol envelope: {label}"))
}

async fn send_and_wait_reply(
    engine: &AcpdEngine,
    rx: &mut broadcast::Receiver<Envelope>,
    corr_id: &str,
    msg_type: &str,
    payload: Value,
) -> Envelope {
    engine
        .handle_envelope(Envelope::new(corr_id, msg_type, now_rfc3339(), payload))
        .await;
    recv_matching(rx, &format!("corr:{corr_id}"), |e| {
        e.correlation_id.as_deref() == Some(corr_id)
    })
    .await
}

async fn fetch_snapshot(
    engine: &AcpdEngine,
    rx: &mut broadcast::Receiver<Envelope>,
    corr_id: &str,
    session_id: &str,
) -> Value {
    let env = send_and_wait_reply(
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

async fn wait_status(
    rx: &mut broadcast::Receiver<Envelope>,
    session_id: &str,
    target_status: &str,
    label: &str,
) -> Envelope {
    recv_matching(rx, label, |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == session_id
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter()
                    .any(|op| op["op"] == "status_update" && op["status"] == target_status)
            })
    })
    .await
}

async fn write_frame(w: &mut tokio::io::DuplexStream, val: &Value) {
    let _ = w.write_all(format!("{val}\n").as_bytes()).await;
    let _ = w.flush().await;
}

async fn write_rpc_ok(
    w: &mut tokio::io::DuplexStream,
    id: &Option<crate::acp::JsonRpcId>,
    result: Value,
) {
    write_frame(w, &json!({ "jsonrpc": "2.0", "id": id, "result": result })).await;
}

async fn write_rpc_err(
    w: &mut tokio::io::DuplexStream,
    id: &Option<crate::acp::JsonRpcId>,
    code: i64,
    message: &str,
) {
    write_frame(
        w,
        &json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": code, "message": message }
        }),
    )
    .await;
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

fn manifest_with_steer(id: &str, default_steer_method: &str) -> ProviderManifest {
    load_provider_manifest_str(
        &format!(
            r#"
schema_version: 1
id: {id}
name: {id}
provider_kind: codex
launch:
  command: {id}
  args: ["acp"]
extensions:
  default_steer_method: "{default_steer_method}"
"#
        ),
        "steer-test.yaml",
    )
    .expect("valid steer test manifest")
}

// ---------------------------------------------------------------------------
// T1: Idempotency deduplication without state pollution
// ---------------------------------------------------------------------------

#[tokio::test]
async fn prompt_send_idempotency_duplicate_ignored_and_no_side_effects() {
    let session_new_calls = Arc::new(AtomicUsize::new(0));
    let prompt_calls: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
    let request_perm_on_second = Arc::new(AtomicBool::new(true));

    struct IdemFactory {
        session_new_calls: Arc<AtomicUsize>,
        prompt_calls: Arc<StdMutex<Vec<String>>>,
        request_perm_on_second: Arc<AtomicBool>,
    }

    impl AgentTransportFactory for IdemFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let session_new_calls = Arc::clone(&self.session_new_calls);
            let prompt_calls = Arc::clone(&self.prompt_calls);
            let request_perm_on_second = Arc::clone(&self.request_perm_on_second);
            Box::pin(async move {
                let (client_read, mut server_write) = tokio::io::duplex(32 * 1024);
                let (server_read, client_write) = tokio::io::duplex(32 * 1024);

                tokio::spawn(async move {
                    let mut reader = BufReader::new(server_read);
                    let mut line = String::new();
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let Ok(frame) = serde_json::from_str::<JsonRpcFrame>(line.trim()) else {
                            line.clear();
                            continue;
                        };
                        line.clear();
                        match frame.method.as_deref() {
                            Some("initialize") => {
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({
                                        "protocolVersion": 1,
                                        "agentCapabilities": { "loadSession": false },
                                        "agentInfo": { "name": "IdemMock", "version": "1.0.0" }
                                    }),
                                )
                                .await;
                            }
                            Some("session/new") => {
                                let n = session_new_calls.fetch_add(1, Ordering::SeqCst) + 1;
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({ "sessionId": format!("acp-idem-{n}") }),
                                )
                                .await;
                            }
                            Some("session/prompt") => {
                                let text = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p["prompt"][0]["text"].as_str())
                                    .unwrap_or("")
                                    .to_string();
                                let call_idx = {
                                    let mut guard = prompt_calls.lock().unwrap();
                                    guard.push(text.clone());
                                    guard.len()
                                };
                                if call_idx == 2 && request_perm_on_second.load(Ordering::SeqCst) {
                                    write_frame(
                                        &mut server_write,
                                        &json!({
                                            "jsonrpc": "2.0",
                                            "id": 701,
                                            "method": "session/request_permission",
                                            "params": {
                                                "sessionId": "acp-idem-1",
                                                "toolCall": {
                                                    "toolCallId": "tc-idem-perm",
                                                    "title": "Verify bypassPermissions unchanged",
                                                    "kind": "execute"
                                                },
                                                "options": [
                                                    { "optionId": "allow_once", "name": "Allow", "kind": "allow_once" }
                                                ]
                                            }
                                        }),
                                    )
                                    .await;
                                    let mut perm_reply = String::new();
                                    let _ = reader.read_line(&mut perm_reply).await;
                                }
                                write_session_update(
                                    &mut server_write,
                                    "acp-idem-1",
                                    json!({
                                        "sessionUpdate": "agent_message_chunk",
                                        "content": { "type": "text", "text": format!("ok:{text}") }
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

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 0,
            ..EngineConfig::default()
        },
        Arc::new(IdemFactory {
            session_new_calls: Arc::clone(&session_new_calls),
            prompt_calls: Arc::clone(&prompt_calls),
            request_perm_on_second: Arc::clone(&request_perm_on_second),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    let create_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "t1-create",
        "session.create",
        json!({
            "sessionId": "s-idem",
            "agentId": "agy",
            "workspacePath": "/workspace/demo-app",
            "bypassPermissions": false,
            "mcpServers": [{ "name": "mcp-initial", "command": "mcp-initial", "args": [] }]
        }),
    )
    .await;
    assert_eq!(create_ack.message_type, "ack");

    // 1. First prompt with clientMessageId executes normally.
    let p1_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "t1-p1",
        "prompt.send",
        json!({
            "sessionId": "s-idem",
            "prompt": "first prompt",
            "clientMessageId": "cmid-dup-1"
        }),
    )
    .await;
    assert_eq!(p1_ack.message_type, "ack");
    assert_eq!(p1_ack.payload["detail"], "accepted");
    wait_status(&mut rx, "s-idem", "idle", "t1-p1-idle").await;

    assert_eq!(session_new_calls.load(Ordering::SeqCst), 1);
    assert_eq!(prompt_calls.lock().unwrap().as_slice(), &["first prompt"]);

    // 2. Duplicate clientMessageId with conflicting prompt, mcpServers, and bypassPermissions MUST
    //    return `duplicate_ignored` without dispatching upstream or mutating session state.
    let dup_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "t1-dup",
        "prompt.send",
        json!({
            "sessionId": "s-idem",
            "prompt": "polluting duplicate prompt",
            "clientMessageId": "cmid-dup-1",
            "bypassPermissions": true,
            "mcpServers": [{ "name": "mcp-polluted", "command": "mcp-polluted", "args": [] }]
        }),
    )
    .await;
    assert_eq!(dup_ack.message_type, "ack");
    assert_eq!(dup_ack.payload["detail"], "duplicate_ignored");
    assert_eq!(dup_ack.payload["clientMessageId"], "cmid-dup-1");
    assert_eq!(session_new_calls.load(Ordering::SeqCst), 1);
    assert_eq!(prompt_calls.lock().unwrap().as_slice(), &["first prompt"]);

    // 3. Follow-up prompt with fresh clientMessageId proves:
    //    - The live connection was NOT detached by the ignored `mcpServers` diff (`session/new` == 1),
    //    - `bypassPermissions` remained `false` (agent's permission request surfaces `approval.requested`).
    let p2_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "t1-p2",
        "prompt.send",
        json!({
            "sessionId": "s-idem",
            "prompt": "second prompt",
            "clientMessageId": "cmid-fresh-2"
        }),
    )
    .await;
    assert_eq!(p2_ack.message_type, "ack");
    assert_eq!(p2_ack.payload["detail"], "accepted");

    let approval = recv_matching(&mut rx, "t1-approval-requested", |e| {
        e.message_type == "approval.requested" && e.payload["sessionId"] == "s-idem"
    })
    .await;
    let approval_id = approval.payload["approvalId"].as_str().unwrap().to_string();

    let decide_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "t1-approve",
        "approval.decide",
        json!({
            "approvalId": approval_id,
            "sessionId": "s-idem",
            "outcome": { "kind": "permission_selected", "optionId": "allow_once" }
        }),
    )
    .await;
    assert_eq!(decide_ack.message_type, "approval.resolved");
    wait_status(&mut rx, "s-idem", "idle", "t1-p2-idle").await;

    assert_eq!(
        session_new_calls.load(Ordering::SeqCst),
        1,
        "ignored duplicate must not detach the existing live connection"
    );
    assert_eq!(
        prompt_calls.lock().unwrap().as_slice(),
        &["first prompt", "second prompt"]
    );

    let snap = fetch_snapshot(&engine, &mut rx, "t1-snap", "s-idem").await;
    let user_prompts: Vec<&str> = snap["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "user_prompt")
        .filter_map(|e| e["text"].as_str())
        .collect();
    assert_eq!(user_prompts, vec!["first prompt", "second prompt"]);

    engine.shutdown().await;
}

// ---------------------------------------------------------------------------
// T2: Idle mcpServers diff detaches live handle and reconnects with updated MCP config
// ---------------------------------------------------------------------------

#[tokio::test]
async fn prompt_send_idle_mcp_servers_diff_detaches_live_and_reconnects() {
    let connect_count = Arc::new(AtomicUsize::new(0));
    let session_new_mcp: Arc<StdMutex<Vec<Value>>> = Arc::new(StdMutex::new(Vec::new()));
    let first_transport_closed = Arc::new(Notify::new());

    struct McpDiffFactory {
        connect_count: Arc<AtomicUsize>,
        session_new_mcp: Arc<StdMutex<Vec<Value>>>,
        first_transport_closed: Arc<Notify>,
    }

    impl AgentTransportFactory for McpDiffFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let conn_num = self.connect_count.fetch_add(1, Ordering::SeqCst) + 1;
            let session_new_mcp = Arc::clone(&self.session_new_mcp);
            let first_transport_closed = Arc::clone(&self.first_transport_closed);
            Box::pin(async move {
                let (client_read, mut server_write) = tokio::io::duplex(32 * 1024);
                let (server_read, client_write) = tokio::io::duplex(32 * 1024);

                tokio::spawn(async move {
                    let mut reader = BufReader::new(server_read);
                    let mut line = String::new();
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let Ok(frame) = serde_json::from_str::<JsonRpcFrame>(line.trim()) else {
                            line.clear();
                            continue;
                        };
                        line.clear();
                        match frame.method.as_deref() {
                            Some("initialize") => {
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({
                                        "protocolVersion": 1,
                                        "agentCapabilities": { "loadSession": false },
                                        "agentInfo": { "name": "McpDiffMock", "version": "1.0.0" }
                                    }),
                                )
                                .await;
                            }
                            Some("session/new") => {
                                let mcp = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p.get("mcpServers"))
                                    .cloned()
                                    .unwrap_or(Value::Null);
                                session_new_mcp.lock().unwrap().push(mcp);
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({ "sessionId": format!("acp-mcp-{conn_num}") }),
                                )
                                .await;
                            }
                            Some("session/prompt") => {
                                write_session_update(
                                    &mut server_write,
                                    &format!("acp-mcp-{conn_num}"),
                                    json!({
                                        "sessionUpdate": "agent_message_chunk",
                                        "content": { "type": "text", "text": format!("conn-{conn_num}") }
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
                            _ => {}
                        }
                    }
                    if conn_num == 1 {
                        first_transport_closed.notify_waiters();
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

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 0,
            ..EngineConfig::default()
        },
        Arc::new(McpDiffFactory {
            connect_count: Arc::clone(&connect_count),
            session_new_mcp: Arc::clone(&session_new_mcp),
            first_transport_closed: Arc::clone(&first_transport_closed),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    let mcp_v1 = json!([{ "name": "mcp-v1", "command": "mcp-v1", "args": [] }]);
    let mcp_v2 = json!([{ "name": "mcp-v2", "command": "mcp-v2", "args": ["--enabled"] }]);

    let create_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "t2-create",
        "session.create",
        json!({
            "sessionId": "s-mcp-diff",
            "agentId": "agy",
            "workspacePath": "/workspace/demo-app",
            "mcpServers": mcp_v1
        }),
    )
    .await;
    assert_eq!(create_ack.message_type, "ack");

    // Turn 1 establishes hot connection #1 with mcp_v1.
    let p1 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t2-p1",
        "prompt.send",
        json!({ "sessionId": "s-mcp-diff", "prompt": "turn 1" }),
    )
    .await;
    assert_eq!(p1.payload["detail"], "accepted");
    wait_status(&mut rx, "s-mcp-diff", "idle", "t2-p1-idle").await;
    assert_eq!(connect_count.load(Ordering::SeqCst), 1);

    // Register EOF waiter before sending Turn 2 with updated mcpServers.
    let closed_fut = first_transport_closed.notified();
    tokio::pin!(closed_fut);

    let p2 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t2-p2",
        "prompt.send",
        json!({
            "sessionId": "s-mcp-diff",
            "prompt": "turn 2 with new mcp",
            "mcpServers": mcp_v2
        }),
    )
    .await;
    assert_eq!(p2.payload["detail"], "accepted");
    tokio::time::timeout(Duration::from_secs(3), closed_fut)
        .await
        .expect("old live transport must be detached and closed on idle mcpServers diff");
    wait_status(&mut rx, "s-mcp-diff", "idle", "t2-p2-idle").await;

    assert_eq!(connect_count.load(Ordering::SeqCst), 2);
    {
        let recorded = session_new_mcp.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        assert_eq!(recorded[0], mcp_v1);
        assert_eq!(recorded[1], mcp_v2);
    }

    // Turn 3 with unchanged mcp_v2 must reuse connection #2 without reconnecting.
    let p3 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t2-p3",
        "prompt.send",
        json!({
            "sessionId": "s-mcp-diff",
            "prompt": "turn 3 same mcp",
            "mcpServers": mcp_v2
        }),
    )
    .await;
    assert_eq!(p3.payload["detail"], "accepted");
    wait_status(&mut rx, "s-mcp-diff", "idle", "t2-p3-idle").await;
    assert_eq!(connect_count.load(Ordering::SeqCst), 2);

    engine.shutdown().await;
}

// ---------------------------------------------------------------------------
// T3: Tier-1 steer fallback matrix (-32601 retry, Tier-2 + single hook eval, PromptRequired)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn tier1_steer_fallback_matrix_unsupported_prompt_required_and_hook_no_double_eval() {
    #[derive(Clone, Copy)]
    enum SteerMode {
        PrimaryUnsupportedFallbackInjected,
        BothUnsupported,
        PromptRequiredAfterTurnIdle,
    }

    let steer_mode = Arc::new(StdMutex::new(SteerMode::PrimaryUnsupportedFallbackInjected));
    let steer_methods_seen: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
    let prompts_seen: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
    let prompt_entered = Arc::new(Notify::new());
    let release_blocked_prompt = Arc::new(Notify::new());
    let turn_idle_observed = Arc::new(Notify::new());
    let block_next_prompt = Arc::new(AtomicBool::new(false));

    struct SteerMatrixFactory {
        steer_mode: Arc<StdMutex<SteerMode>>,
        steer_methods_seen: Arc<StdMutex<Vec<String>>>,
        prompts_seen: Arc<StdMutex<Vec<String>>>,
        prompt_entered: Arc<Notify>,
        release_blocked_prompt: Arc<Notify>,
        turn_idle_observed: Arc<Notify>,
        block_next_prompt: Arc<AtomicBool>,
    }

    impl AgentTransportFactory for SteerMatrixFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let steer_mode = Arc::clone(&self.steer_mode);
            let steer_methods_seen = Arc::clone(&self.steer_methods_seen);
            let prompts_seen = Arc::clone(&self.prompts_seen);
            let prompt_entered = Arc::clone(&self.prompt_entered);
            let release_blocked_prompt = Arc::clone(&self.release_blocked_prompt);
            let turn_idle_observed = Arc::clone(&self.turn_idle_observed);
            let block_next_prompt = Arc::clone(&self.block_next_prompt);
            Box::pin(async move {
                let (client_read, server_write) = tokio::io::duplex(64 * 1024);
                let (server_read, client_write) = tokio::io::duplex(64 * 1024);
                let server_write = Arc::new(tokio::sync::Mutex::new(server_write));
                let active_cancel_tx: Arc<
                    tokio::sync::Mutex<Option<oneshot::Sender<&'static str>>>,
                > = Arc::new(tokio::sync::Mutex::new(None));

                tokio::spawn(async move {
                    let mut reader = BufReader::new(server_read);
                    let mut line = String::new();
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let Ok(frame) = serde_json::from_str::<JsonRpcFrame>(line.trim()) else {
                            line.clear();
                            continue;
                        };
                        line.clear();
                        let method = frame.method.as_deref().unwrap_or("");
                        match method {
                            "initialize" => {
                                let mut w = server_write.lock().await;
                                write_rpc_ok(
                                    &mut w,
                                    &frame.id,
                                    json!({
                                        "protocolVersion": 1,
                                        "agentCapabilities": { "loadSession": false },
                                        "agentInfo": { "name": "SteerMatrixMock", "version": "1.0.0" },
                                        "_meta": {
                                            "steering": {
                                                "supported": true,
                                                "method": "_vendor/steer"
                                            }
                                        }
                                    }),
                                )
                                .await;
                            }
                            "session/new" => {
                                let mut w = server_write.lock().await;
                                write_rpc_ok(
                                    &mut w,
                                    &frame.id,
                                    json!({ "sessionId": "acp-steer-matrix-1" }),
                                )
                                .await;
                            }
                            "session/cancel" => {
                                if let Some(tx) = active_cancel_tx.lock().await.take() {
                                    let _ = tx.send("cancelled");
                                }
                            }
                            "session/prompt" => {
                                let text = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p["prompt"][0]["text"].as_str())
                                    .unwrap_or("")
                                    .to_string();
                                prompts_seen.lock().unwrap().push(text.clone());
                                let should_block = block_next_prompt.swap(false, Ordering::SeqCst);
                                let w = Arc::clone(&server_write);
                                let entered = Arc::clone(&prompt_entered);
                                let release = Arc::clone(&release_blocked_prompt);
                                let cancel_slot = Arc::clone(&active_cancel_tx);
                                let fid = frame.id.clone();
                                tokio::spawn(async move {
                                    let stop_reason = if should_block {
                                        let (tx, rx) = oneshot::channel();
                                        *cancel_slot.lock().await = Some(tx);
                                        entered.notify_one();
                                        tokio::select! {
                                            res = rx => res.unwrap_or("end_turn"),
                                            _ = release.notified() => "end_turn",
                                        }
                                    } else {
                                        "end_turn"
                                    };
                                    let mut guard = w.lock().await;
                                    if stop_reason == "end_turn" {
                                        write_session_update(
                                            &mut guard,
                                            "acp-steer-matrix-1",
                                            json!({
                                                "sessionUpdate": "agent_message_chunk",
                                                "content": { "type": "text", "text": format!("reply:{text}") }
                                            }),
                                        )
                                        .await;
                                    }
                                    write_rpc_ok(
                                        &mut guard,
                                        &fid,
                                        json!({ "stopReason": stop_reason }),
                                    )
                                    .await;
                                });
                            }
                            "_vendor/steer" | "_fallback/steer" => {
                                steer_methods_seen.lock().unwrap().push(method.to_string());
                                let mode = *steer_mode.lock().unwrap();
                                match (mode, method) {
                                    (
                                        SteerMode::PrimaryUnsupportedFallbackInjected,
                                        "_vendor/steer",
                                    ) => {
                                        let mut w = server_write.lock().await;
                                        write_rpc_err(
                                            &mut w,
                                            &frame.id,
                                            -32601,
                                            "Method not found",
                                        )
                                        .await;
                                    }
                                    (
                                        SteerMode::PrimaryUnsupportedFallbackInjected,
                                        "_fallback/steer",
                                    ) => {
                                        let mut w = server_write.lock().await;
                                        write_rpc_ok(
                                            &mut w,
                                            &frame.id,
                                            json!({ "outcome": "injected" }),
                                        )
                                        .await;
                                    }
                                    (SteerMode::BothUnsupported, _) => {
                                        let mut w = server_write.lock().await;
                                        write_rpc_err(
                                            &mut w,
                                            &frame.id,
                                            -32601,
                                            "Method not found",
                                        )
                                        .await;
                                    }
                                    (SteerMode::PromptRequiredAfterTurnIdle, "_vendor/steer") => {
                                        // Complete the in-flight turn FIRST, wait until the test
                                        // confirms the engine settled to Idle, then answer
                                        // `promptRequired` so the engine deterministically takes
                                        // the reserve-and-start-new-turn branch.
                                        if let Some(tx) = active_cancel_tx.lock().await.take() {
                                            let _ = tx.send("end_turn");
                                        }
                                        let w = Arc::clone(&server_write);
                                        let idle_obs = Arc::clone(&turn_idle_observed);
                                        let fid = frame.id.clone();
                                        tokio::spawn(async move {
                                            idle_obs.notified().await;
                                            let mut guard = w.lock().await;
                                            write_rpc_ok(
                                                &mut guard,
                                                &fid,
                                                json!({ "outcome": "promptRequired" }),
                                            )
                                            .await;
                                        });
                                    }
                                    _ => {}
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

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            manifests: vec![manifest_with_steer("codex", "_fallback/steer")],
            coalesce_window_ms: 0,
            ..EngineConfig::default()
        },
        Arc::new(SteerMatrixFactory {
            steer_mode: Arc::clone(&steer_mode),
            steer_methods_seen: Arc::clone(&steer_methods_seen),
            prompts_seen: Arc::clone(&prompts_seen),
            prompt_entered: Arc::clone(&prompt_entered),
            release_blocked_prompt: Arc::clone(&release_blocked_prompt),
            turn_idle_observed: Arc::clone(&turn_idle_observed),
            block_next_prompt: Arc::clone(&block_next_prompt),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    // --- Case A: Primary `_vendor/steer` returns -32601 -> auto-retries `_fallback/steer` ---
    let c1 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t3-c1",
        "session.create",
        json!({ "sessionId": "s-steer-a", "agentId": "codex", "workspacePath": "/workspace/demo-app" }),
    )
    .await;
    assert_eq!(c1.message_type, "ack");

    block_next_prompt.store(true, Ordering::SeqCst);
    let p1 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t3-a-p1",
        "prompt.send",
        json!({ "sessionId": "s-steer-a", "prompt": "turn A" }),
    )
    .await;
    assert_eq!(p1.payload["detail"], "accepted");
    tokio::time::timeout(Duration::from_secs(3), prompt_entered.notified())
        .await
        .expect("turn A entered");

    let st_a = send_and_wait_reply(
        &engine,
        &mut rx,
        "t3-a-steer",
        "prompt.send",
        json!({
            "sessionId": "s-steer-a",
            "prompt": "steer via fallback method",
            "dispatchMode": "steer"
        }),
    )
    .await;
    assert_eq!(st_a.message_type, "ack");
    assert_eq!(st_a.payload["detail"], "steered");
    assert_eq!(
        steer_methods_seen.lock().unwrap().as_slice(),
        &["_vendor/steer", "_fallback/steer"]
    );
    release_blocked_prompt.notify_one();
    wait_status(&mut rx, "s-steer-a", "idle", "t3-a-idle").await;

    // --- Case B: Both steer methods return -32601 -> Tier-2 fallback & before_prompt runs ONCE ---
    steer_methods_seen.lock().unwrap().clear();
    prompts_seen.lock().unwrap().clear();
    *steer_mode.lock().unwrap() = SteerMode::BothUnsupported;

    let c2 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t3-c2",
        "session.create",
        json!({
            "sessionId": "s-steer-b",
            "agentId": "codex",
            "workspacePath": "/workspace/demo-app",
            "hookSubscriptions": [
                { "event": "before_prompt", "timeoutMs": 3000, "failurePolicy": "fail_closed" }
            ]
        }),
    )
    .await;
    assert_eq!(c2.message_type, "ack");

    block_next_prompt.store(true, Ordering::SeqCst);
    let p2 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t3-b-p1",
        "prompt.send",
        json!({ "sessionId": "s-steer-b", "prompt": "turn B" }),
    )
    .await;
    assert_eq!(p2.payload["detail"], "accepted");

    let hook_turn_b = recv_matching(&mut rx, "t3-b-hook-turn1", |e| {
        e.message_type == "host.hook.invoke" && e.payload["sessionId"] == "s-steer-b"
    })
    .await;
    let inv_b1 = hook_turn_b.payload["invocationId"]
        .as_str()
        .unwrap()
        .to_string();
    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t3-b-hr1",
        "host.hook.result",
        json!({ "invocationId": inv_b1, "sessionId": "s-steer-b", "action": "continue" }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(3), prompt_entered.notified())
        .await
        .expect("turn B entered");

    // Dispatch steer concurrently because `handle_prompt_send` awaits `before_prompt` hook inline.
    let engine_steer = engine.clone();
    let steer_task = tokio::spawn(async move {
        engine_steer
            .handle_envelope(Envelope::new(
                "t3-b-steer",
                "prompt.send",
                now_rfc3339(),
                json!({
                    "sessionId": "s-steer-b",
                    "prompt": "raw steer payload",
                    "dispatchMode": "steer"
                }),
            ))
            .await;
    });

    let hook_steer = recv_matching(&mut rx, "t3-b-hook-steer", |e| {
        e.message_type == "host.hook.invoke" && e.payload["sessionId"] == "s-steer-b"
    })
    .await;
    assert_eq!(hook_steer.payload["prompt"], "raw steer payload");
    let inv_steer = hook_steer.payload["invocationId"]
        .as_str()
        .unwrap()
        .to_string();
    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t3-b-hr-steer",
        "host.hook.result",
        json!({
            "invocationId": inv_steer,
            "sessionId": "s-steer-b",
            "action": "continue",
            "prompt": "[hook-once] raw steer payload"
        }),
    )
    .await;

    steer_task.await.expect("steer task joined");

    // Drain events until the Tier-2 steered turn finishes `end_turn` -> `idle`, asserting ZERO
    // second `host.hook.invoke` for the steered prompt.
    let mut saw_steer_ack = false;
    let mut saw_steered_reply_idle = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !(saw_steer_ack && saw_steered_reply_idle) {
            let ev = rx.recv().await.expect("broadcast open");
            if ev.message_type == "host.hook.invoke" && ev.payload["sessionId"] == "s-steer-b" {
                panic!(
                    "before_prompt hook must NOT be evaluated twice on Tier-1 -> Tier-2 fallback"
                );
            }
            if ev.correlation_id.as_deref() == Some("t3-b-steer") {
                assert_eq!(ev.message_type, "ack");
                assert_eq!(ev.payload["detail"], "steer_cancelling");
                saw_steer_ack = true;
            }
            if ev.message_type == "session.delta" && ev.payload["sessionId"] == "s-steer-b" {
                if let Some(ops) = ev.payload["ops"].as_array() {
                    if ops.iter().any(|o| {
                        o["op"] == "status_update"
                            && o["status"] == "idle"
                            && o["lastStopReason"] == "end_turn"
                    }) {
                        saw_steered_reply_idle = true;
                    }
                }
            }
        }
    })
    .await
    .expect("Tier-2 fallback turn completed");

    assert_eq!(
        steer_methods_seen.lock().unwrap().as_slice(),
        &["_vendor/steer", "_fallback/steer"]
    );
    assert_eq!(
        prompts_seen.lock().unwrap().as_slice(),
        &["turn B", "[hook-once] raw steer payload"]
    );

    // --- Case C: PromptRequired after Turn settles -> reserves & starts new turn with `accepted` ---
    steer_methods_seen.lock().unwrap().clear();
    prompts_seen.lock().unwrap().clear();
    *steer_mode.lock().unwrap() = SteerMode::PromptRequiredAfterTurnIdle;

    let c3 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t3-c3",
        "session.create",
        json!({ "sessionId": "s-steer-c", "agentId": "codex", "workspacePath": "/workspace/demo-app" }),
    )
    .await;
    assert_eq!(c3.message_type, "ack");

    block_next_prompt.store(true, Ordering::SeqCst);
    let p3 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t3-c-p1",
        "prompt.send",
        json!({ "sessionId": "s-steer-c", "prompt": "turn C racing finish" }),
    )
    .await;
    assert_eq!(p3.payload["detail"], "accepted");
    tokio::time::timeout(Duration::from_secs(3), prompt_entered.notified())
        .await
        .expect("turn C entered");

    let engine_c = engine.clone();
    let steer_c_task = tokio::spawn(async move {
        engine_c
            .handle_envelope(Envelope::new(
                "t3-c-steer",
                "prompt.send",
                now_rfc3339(),
                json!({
                    "sessionId": "s-steer-c",
                    "prompt": "follow-up after PromptRequired",
                    "dispatchMode": "steer"
                }),
            ))
            .await;
    });

    // Wait for Turn C to settle to Idle, then allow `_vendor/steer` to return `promptRequired`.
    wait_status(&mut rx, "s-steer-c", "idle", "t3-c-turn1-idle").await;
    turn_idle_observed.notify_one();

    let steer_c_ack = recv_matching(&mut rx, "t3-c-steer-ack", |e| {
        e.correlation_id.as_deref() == Some("t3-c-steer")
    })
    .await;
    steer_c_task.await.expect("steer C task joined");
    assert_eq!(steer_c_ack.message_type, "ack");
    assert_eq!(steer_c_ack.payload["detail"], "accepted");

    wait_status(&mut rx, "s-steer-c", "idle", "t3-c-turn2-idle").await;
    assert_eq!(
        prompts_seen.lock().unwrap().as_slice(),
        &["turn C racing finish", "follow-up after PromptRequired"]
    );

    engine.shutdown().await;
}

// ---------------------------------------------------------------------------
// T4: Cancel during fail_open before_prompt + Reject cleanup (FIFO pause, child_completed, steer drain)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cancel_and_steer_during_before_prompt_hook_preserve_cancel_before_turn_start_and_reject_cleanup(
) {
    let prompts_seen: Arc<StdMutex<Vec<(String, String)>>> = Arc::new(StdMutex::new(Vec::new()));

    struct HookEchoFactory {
        prompts_seen: Arc<StdMutex<Vec<(String, String)>>>,
        next_sid: AtomicUsize,
    }

    impl AgentTransportFactory for HookEchoFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let prompts_seen = Arc::clone(&self.prompts_seen);
            let acp_sid = format!(
                "acp-t4-{}",
                self.next_sid.fetch_add(1, Ordering::SeqCst) + 1
            );
            Box::pin(async move {
                let (client_read, mut server_write) = tokio::io::duplex(32 * 1024);
                let (server_read, client_write) = tokio::io::duplex(32 * 1024);

                tokio::spawn(async move {
                    let mut reader = BufReader::new(server_read);
                    let mut line = String::new();
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let Ok(frame) = serde_json::from_str::<JsonRpcFrame>(line.trim()) else {
                            line.clear();
                            continue;
                        };
                        line.clear();
                        match frame.method.as_deref() {
                            Some("initialize") => {
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({
                                        "protocolVersion": 1,
                                        "agentCapabilities": { "loadSession": false },
                                        "agentInfo": { "name": "HookEcho", "version": "1.0.0" }
                                    }),
                                )
                                .await;
                            }
                            Some("session/new") => {
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({ "sessionId": acp_sid }),
                                )
                                .await;
                            }
                            Some("session/prompt") => {
                                let text = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p["prompt"][0]["text"].as_str())
                                    .unwrap_or("")
                                    .to_string();
                                prompts_seen
                                    .lock()
                                    .unwrap()
                                    .push((acp_sid.clone(), text.clone()));
                                write_session_update(
                                    &mut server_write,
                                    &acp_sid,
                                    json!({
                                        "sessionUpdate": "agent_message_chunk",
                                        "content": { "type": "text", "text": format!("ok:{text}") }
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

    let mut runtime = RuntimeConfig::default();
    runtime.timeouts.cancel_grace = Duration::from_secs(5);
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 0,
            runtime,
            ..EngineConfig::default()
        },
        Arc::new(HookEchoFactory {
            prompts_seen: Arc::clone(&prompts_seen),
            next_sid: AtomicUsize::new(0),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    // --- Part A: `fail_open` before_prompt on a HOT session + `prompt.cancel` ---
    let c_open = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-c-open",
        "session.create",
        json!({
            "sessionId": "s-hook-open",
            "agentId": "agy",
            "workspacePath": "/workspace/demo-app",
            "hookSubscriptions": [
                { "event": "before_prompt", "timeoutMs": 5000, "failurePolicy": "fail_open" }
            ]
        }),
    )
    .await;
    assert_eq!(c_open.message_type, "ack");

    // Warm up live connection on Turn 1.
    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-open-p1",
        "prompt.send",
        json!({ "sessionId": "s-hook-open", "prompt": "warmup turn" }),
    )
    .await;
    let inv1 = recv_matching(&mut rx, "t4-open-hook1", |e| {
        e.message_type == "host.hook.invoke" && e.payload["sessionId"] == "s-hook-open"
    })
    .await;
    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-open-hr1",
        "host.hook.result",
        json!({
            "invocationId": inv1.payload["invocationId"],
            "sessionId": "s-hook-open",
            "action": "continue"
        }),
    )
    .await;
    wait_status(&mut rx, "s-hook-open", "idle", "t4-open-turn1-idle").await;
    assert_eq!(prompts_seen.lock().unwrap().len(), 1);

    // Turn 2 parks on `before_prompt`; cancel arrives while hook is pending.
    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-open-p2",
        "prompt.send",
        json!({ "sessionId": "s-hook-open", "prompt": "must not resurrect" }),
    )
    .await;
    let _inv2 = recv_matching(&mut rx, "t4-open-hook2", |e| {
        e.message_type == "host.hook.invoke" && e.payload["sessionId"] == "s-hook-open"
    })
    .await;

    let cancel_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-open-cancel",
        "prompt.cancel",
        json!({ "sessionId": "s-hook-open" }),
    )
    .await;
    assert_eq!(cancel_ack.message_type, "ack");

    let cancelled_delta =
        wait_status(&mut rx, "s-hook-open", "idle", "t4-open-turn2-cancelled").await;
    assert!(cancelled_delta.payload["ops"]
        .as_array()
        .unwrap()
        .iter()
        .any(|op| {
            op["op"] == "status_update"
                && op["status"] == "idle"
                && op["lastStopReason"] == "cancelled"
        }));
    assert_eq!(
        prompts_seen.lock().unwrap().len(),
        1,
        "fail_open Continue after prompt.cancel must never resurrect upstream session/prompt"
    );

    // Follow-up Turn 3 still works cleanly on the hot session.
    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-open-p3",
        "prompt.send",
        json!({ "sessionId": "s-hook-open", "prompt": "healthy after cancel" }),
    )
    .await;
    let inv3 = recv_matching(&mut rx, "t4-open-hook3", |e| {
        e.message_type == "host.hook.invoke" && e.payload["sessionId"] == "s-hook-open"
    })
    .await;
    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-open-hr3",
        "host.hook.result",
        json!({
            "invocationId": inv3.payload["invocationId"],
            "sessionId": "s-hook-open",
            "action": "continue"
        }),
    )
    .await;
    wait_status(&mut rx, "s-hook-open", "idle", "t4-open-turn3-idle").await;
    assert_eq!(prompts_seen.lock().unwrap().len(), 2);

    // --- Part B: Reject pauses FIFO queue ("error") + emits child_completed(Failed) ---
    prompts_seen.lock().unwrap().clear();
    let c_rej = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-c-rej",
        "session.create",
        json!({
            "sessionId": "s-hook-rej-fifo",
            "agentId": "agy",
            "workspacePath": "/workspace/demo-app",
            "hookSubscriptions": [
                { "event": "before_prompt", "timeoutMs": 5000, "failurePolicy": "fail_closed" }
            ]
        }),
    )
    .await;
    assert_eq!(c_rej.message_type, "ack");

    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-rej-p1",
        "prompt.send",
        json!({
            "sessionId": "s-hook-rej-fifo",
            "prompt": "blocked prompt",
            "sourceSessionId": "parent-sess-fifo"
        }),
    )
    .await;
    let inv_rej = recv_matching(&mut rx, "t4-rej-hook", |e| {
        e.message_type == "host.hook.invoke" && e.payload["sessionId"] == "s-hook-rej-fifo"
    })
    .await;

    let q_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-rej-q1",
        "prompt.send",
        json!({
            "sessionId": "s-hook-rej-fifo",
            "prompt": "queued behind rejected"
        }),
    )
    .await;
    assert_eq!(q_ack.payload["detail"], "queued");

    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-rej-res",
        "host.hook.result",
        json!({
            "invocationId": inv_rej.payload["invocationId"],
            "sessionId": "s-hook-rej-fifo",
            "action": "reject",
            "reason": "policy denied"
        }),
    )
    .await;

    let child_ev = recv_matching(&mut rx, "t4-rej-child-completed", |e| {
        e.message_type == "orchestration.child_completed"
            && e.payload["childSessionId"] == "s-hook-rej-fifo"
    })
    .await;
    assert_eq!(child_ev.payload["parentSessionId"], "parent-sess-fifo");
    assert_eq!(child_ev.payload["status"], "failed");
    assert!(child_ev.payload["summary"]
        .as_str()
        .unwrap_or("")
        .contains("policy denied"));

    let snap_rej = fetch_snapshot(&engine, &mut rx, "t4-rej-snap", "s-hook-rej-fifo").await;
    assert_eq!(snap_rej["header"]["status"], "idle");
    assert_eq!(snap_rej["isQueuePaused"], true);
    assert_eq!(snap_rej["queuePauseReason"], "error");
    assert_eq!(snap_rej["queuedPrompts"].as_array().unwrap().len(), 1);
    assert_eq!(
        snap_rej["queuedPrompts"][0]["text"],
        "queued behind rejected"
    );
    assert!(prompts_seen.lock().unwrap().is_empty());

    // --- Part C: Reject drains buffered `steer_buffer` items strictly in FIFO order ---
    prompts_seen.lock().unwrap().clear();
    let c_st = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-c-st",
        "session.create",
        json!({
            "sessionId": "s-hook-rej-steer",
            "agentId": "agy",
            "workspacePath": "/workspace/demo-app",
            "hookSubscriptions": [
                { "event": "before_prompt", "timeoutMs": 5000, "failurePolicy": "fail_closed" }
            ]
        }),
    )
    .await;
    assert_eq!(c_st.message_type, "ack");

    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-st-p1",
        "prompt.send",
        json!({
            "sessionId": "s-hook-rej-steer",
            "prompt": "rejected primary turn",
            "sourceSessionId": "parent-sess-steer"
        }),
    )
    .await;
    let inv_st1 = recv_matching(&mut rx, "t4-st-hook1", |e| {
        e.message_type == "host.hook.invoke" && e.payload["sessionId"] == "s-hook-rej-steer"
    })
    .await;

    // Buffer two Tier-2 steers while Turn 1 awaits its hook reply.
    let s1 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-st-1",
        "prompt.send",
        json!({
            "sessionId": "s-hook-rej-steer",
            "prompt": "steer-first",
            "dispatchMode": "steer"
        }),
    )
    .await;
    assert_eq!(s1.payload["detail"], "steer_cancelling");
    let s2 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-st-2",
        "prompt.send",
        json!({
            "sessionId": "s-hook-rej-steer",
            "prompt": "steer-second",
            "dispatchMode": "steer"
        }),
    )
    .await;
    assert_eq!(s2.payload["detail"], "steer_cancelling");

    // Reject Turn 1 -> emits child_completed(Failed) and drains steer-first, then steer-second.
    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-st-rej",
        "host.hook.result",
        json!({
            "invocationId": inv_st1.payload["invocationId"],
            "sessionId": "s-hook-rej-steer",
            "action": "reject",
            "reason": "primary denied"
        }),
    )
    .await;

    let mut saw_child_failed = false;
    let inv_steer_a = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ev = rx.recv().await.expect("broadcast open");
            if ev.message_type == "orchestration.child_completed"
                && ev.payload["childSessionId"] == "s-hook-rej-steer"
            {
                assert_eq!(ev.payload["status"], "failed");
                saw_child_failed = true;
            }
            if ev.message_type == "host.hook.invoke"
                && ev.payload["sessionId"] == "s-hook-rej-steer"
            {
                break ev;
            }
        }
    })
    .await
    .expect("steer-first hook invoke");
    assert_eq!(inv_steer_a.payload["prompt"], "steer-first");
    if !saw_child_failed {
        let ev = recv_matching(&mut rx, "t4-st-child-failed", |e| {
            e.message_type == "orchestration.child_completed"
                && e.payload["childSessionId"] == "s-hook-rej-steer"
        })
        .await;
        assert_eq!(ev.payload["status"], "failed");
    }

    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-st-hr-a",
        "host.hook.result",
        json!({
            "invocationId": inv_steer_a.payload["invocationId"],
            "sessionId": "s-hook-rej-steer",
            "action": "continue"
        }),
    )
    .await;

    let inv_steer_b = recv_matching(&mut rx, "t4-st-hook-b", |e| {
        e.message_type == "host.hook.invoke" && e.payload["sessionId"] == "s-hook-rej-steer"
    })
    .await;
    assert_eq!(inv_steer_b.payload["prompt"], "steer-second");
    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t4-st-hr-b",
        "host.hook.result",
        json!({
            "invocationId": inv_steer_b.payload["invocationId"],
            "sessionId": "s-hook-rej-steer",
            "action": "continue"
        }),
    )
    .await;

    wait_status(&mut rx, "s-hook-rej-steer", "idle", "t4-st-final-idle").await;

    let dispatched: Vec<String> = prompts_seen
        .lock()
        .unwrap()
        .iter()
        .map(|(_, text)| text.clone())
        .collect();
    assert_eq!(dispatched, vec!["steer-first", "steer-second"]);

    engine.shutdown().await;
}

// ---------------------------------------------------------------------------
// T5: Queue control Pause semantics & Update preserving mixed [Image, Text] blocks
// ---------------------------------------------------------------------------

#[tokio::test]
async fn queue_control_update_preserves_mixed_blocks_and_pause_semantics() {
    let prompt_blocks_seen: Arc<StdMutex<Vec<Vec<Value>>>> = Arc::new(StdMutex::new(Vec::new()));
    let turn1_entered = Arc::new(Notify::new());
    let turn1_release = Arc::new(Notify::new());
    let hold_first = Arc::new(AtomicBool::new(true));

    struct QueueBlockFactory {
        prompt_blocks_seen: Arc<StdMutex<Vec<Vec<Value>>>>,
        turn1_entered: Arc<Notify>,
        turn1_release: Arc<Notify>,
        hold_first: Arc<AtomicBool>,
    }

    impl AgentTransportFactory for QueueBlockFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let prompt_blocks_seen = Arc::clone(&self.prompt_blocks_seen);
            let turn1_entered = Arc::clone(&self.turn1_entered);
            let turn1_release = Arc::clone(&self.turn1_release);
            let hold_first = Arc::clone(&self.hold_first);
            Box::pin(async move {
                let (client_read, server_write) = tokio::io::duplex(32 * 1024);
                let (server_read, client_write) = tokio::io::duplex(32 * 1024);
                let server_write = Arc::new(tokio::sync::Mutex::new(server_write));

                tokio::spawn(async move {
                    let mut reader = BufReader::new(server_read);
                    let mut line = String::new();
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let Ok(frame) = serde_json::from_str::<JsonRpcFrame>(line.trim()) else {
                            line.clear();
                            continue;
                        };
                        line.clear();
                        match frame.method.as_deref() {
                            Some("initialize") => {
                                let mut w = server_write.lock().await;
                                write_rpc_ok(
                                    &mut w,
                                    &frame.id,
                                    json!({
                                        "protocolVersion": 1,
                                        "agentCapabilities": { "loadSession": false },
                                        "agentInfo": { "name": "QueueMock", "version": "1.0.0" }
                                    }),
                                )
                                .await;
                            }
                            Some("session/new") => {
                                let mut w = server_write.lock().await;
                                write_rpc_ok(&mut w, &frame.id, json!({ "sessionId": "acp-q-1" }))
                                    .await;
                            }
                            Some("session/prompt") => {
                                let blocks = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p["prompt"].as_array())
                                    .cloned()
                                    .unwrap_or_default();
                                prompt_blocks_seen.lock().unwrap().push(blocks);
                                let should_hold = hold_first.swap(false, Ordering::SeqCst);
                                let w = Arc::clone(&server_write);
                                let entered = Arc::clone(&turn1_entered);
                                let release = Arc::clone(&turn1_release);
                                let fid = frame.id.clone();
                                tokio::spawn(async move {
                                    if should_hold {
                                        entered.notify_one();
                                        release.notified().await;
                                    }
                                    let mut guard = w.lock().await;
                                    write_rpc_ok(
                                        &mut guard,
                                        &fid,
                                        json!({ "stopReason": "end_turn" }),
                                    )
                                    .await;
                                });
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

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 0,
            ..EngineConfig::default()
        },
        Arc::new(QueueBlockFactory {
            prompt_blocks_seen: Arc::clone(&prompt_blocks_seen),
            turn1_entered: Arc::clone(&turn1_entered),
            turn1_release: Arc::clone(&turn1_release),
            hold_first: Arc::clone(&hold_first),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t5-c",
        "session.create",
        json!({ "sessionId": "s-qctl", "agentId": "agy", "workspacePath": "/workspace/demo-app" }),
    )
    .await;

    // 1. Pause on an empty queue is a strict no-op.
    let empty_pause = send_and_wait_reply(
        &engine,
        &mut rx,
        "t5-pause-empty",
        "prompt.queue.control",
        json!({ "sessionId": "s-qctl", "action": "pause" }),
    )
    .await;
    assert_eq!(empty_pause.message_type, "ack");
    let snap_empty = fetch_snapshot(&engine, &mut rx, "t5-snap-empty", "s-qctl").await;
    assert_eq!(snap_empty["isQueuePaused"], false);
    assert!(snap_empty["queuePauseReason"].is_null());

    // 2. Start blocking Turn 1, then enqueue a mixed [Image, Text, Text] prompt.
    let p1 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t5-p1",
        "prompt.send",
        json!({ "sessionId": "s-qctl", "prompt": "turn 1" }),
    )
    .await;
    assert_eq!(p1.payload["detail"], "accepted");
    tokio::time::timeout(Duration::from_secs(3), turn1_entered.notified())
        .await
        .expect("turn 1 entered");

    let q_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "t5-q1",
        "prompt.send",
        json!({
            "sessionId": "s-qctl",
            "prompt": "original first text",
            "blocks": [
                { "type": "image", "data": "iVBORw0KGgoAAAANSUhEUg==", "mimeType": "image/png" },
                { "type": "text", "text": "original first text" },
                { "type": "text", "text": "secondary trailing text" }
            ]
        }),
    )
    .await;
    assert_eq!(q_ack.payload["detail"], "queued");

    let snap_queued = fetch_snapshot(&engine, &mut rx, "t5-snap-q", "s-qctl").await;
    let item_id = snap_queued["queuedPrompts"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // 3. Non-empty Pause + text-only Update preserving the Image block and replacing first Text.
    let pause_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "t5-pause-nonempty",
        "prompt.queue.control",
        json!({ "sessionId": "s-qctl", "action": "pause" }),
    )
    .await;
    assert_eq!(pause_ack.message_type, "ack");

    let upd_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "t5-update",
        "prompt.queue.control",
        json!({
            "sessionId": "s-qctl",
            "action": "update",
            "itemId": item_id,
            "text": "updated first text"
        }),
    )
    .await;
    assert_eq!(upd_ack.message_type, "ack");

    // 4. Release Turn 1 -> paused queue MUST block dequeuing.
    turn1_release.notify_one();
    wait_status(&mut rx, "s-qctl", "idle", "t5-turn1-idle").await;

    let snap_paused = fetch_snapshot(&engine, &mut rx, "t5-snap-paused", "s-qctl").await;
    assert_eq!(snap_paused["header"]["status"], "idle");
    assert_eq!(snap_paused["isQueuePaused"], true);
    assert_eq!(snap_paused["queuePauseReason"], "manual");
    assert_eq!(snap_paused["queuedPrompts"].as_array().unwrap().len(), 1);
    assert_eq!(
        snap_paused["queuedPrompts"][0]["text"],
        "updated first text"
    );
    assert_eq!(prompt_blocks_seen.lock().unwrap().len(), 1);

    // 5. Resume dispatches the updated queued item with intact Image + updated first Text.
    let resume_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "t5-resume",
        "prompt.queue.control",
        json!({ "sessionId": "s-qctl", "action": "resume" }),
    )
    .await;
    assert_eq!(resume_ack.message_type, "ack");
    wait_status(&mut rx, "s-qctl", "idle", "t5-turn2-idle").await;

    {
        let recorded = prompt_blocks_seen.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        let dispatched_blocks = &recorded[1];
        assert_eq!(dispatched_blocks.len(), 3);
        assert_eq!(dispatched_blocks[0]["type"], "image");
        assert_eq!(dispatched_blocks[0]["data"], "iVBORw0KGgoAAAANSUhEUg==");
        assert_eq!(dispatched_blocks[0]["mimeType"], "image/png");
        assert_eq!(dispatched_blocks[1]["type"], "text");
        assert_eq!(dispatched_blocks[1]["text"], "updated first text");
        assert_eq!(dispatched_blocks[2]["type"], "text");
        assert_eq!(dispatched_blocks[2]["text"], "secondary trailing text");
    }

    engine.shutdown().await;
}

// ---------------------------------------------------------------------------
// T6: Single-turn config restore after normal and failed turns
// (Deliberately does NOT lock `Cancelled` skip behavior, which is not mandated by ADR 0002.)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn single_turn_config_restore_applies_after_normal_and_failed_turns() {
    let rpc_trace: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
    let fail_second_prompt = Arc::new(AtomicBool::new(true));

    struct ConfigRestoreFactory {
        rpc_trace: Arc<StdMutex<Vec<String>>>,
        fail_second_prompt: Arc<AtomicBool>,
    }

    impl AgentTransportFactory for ConfigRestoreFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let rpc_trace = Arc::clone(&self.rpc_trace);
            let fail_second_prompt = Arc::clone(&self.fail_second_prompt);
            Box::pin(async move {
                let (client_read, mut server_write) = tokio::io::duplex(32 * 1024);
                let (server_read, client_write) = tokio::io::duplex(32 * 1024);

                tokio::spawn(async move {
                    let mut reader = BufReader::new(server_read);
                    let mut line = String::new();
                    let mut cur_model = "m-base".to_string();
                    let mut cur_mode = "code".to_string();
                    let mut prompt_idx = 0usize;

                    let build_config_options = |model: &str, mode: &str| {
                        json!([
                            {
                                "id": "model",
                                "name": "Model",
                                "category": "model",
                                "type": "select",
                                "currentValue": model,
                                "options": [
                                    { "value": "m-base", "name": "Base Model" },
                                    { "value": "m-temp", "name": "Temp Model" }
                                ]
                            },
                            {
                                "id": "mode",
                                "name": "Mode",
                                "category": "mode",
                                "type": "select",
                                "currentValue": mode,
                                "options": [
                                    { "value": "code", "name": "Code" },
                                    { "value": "plan", "name": "Plan" }
                                ]
                            }
                        ])
                    };

                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let Ok(frame) = serde_json::from_str::<JsonRpcFrame>(line.trim()) else {
                            line.clear();
                            continue;
                        };
                        line.clear();
                        match frame.method.as_deref() {
                            Some("initialize") => {
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({
                                        "protocolVersion": 1,
                                        "agentCapabilities": { "loadSession": false },
                                        "agentInfo": { "name": "ConfigMock", "version": "1.0.0" }
                                    }),
                                )
                                .await;
                            }
                            Some("session/new") => {
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({
                                        "sessionId": "acp-cfg-1",
                                        "configOptions": build_config_options(&cur_model, &cur_mode)
                                    }),
                                )
                                .await;
                            }
                            Some("session/set_config_option") => {
                                let cid = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p["configId"].as_str())
                                    .unwrap_or("");
                                let val = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p["value"].as_str())
                                    .unwrap_or("");
                                rpc_trace.lock().unwrap().push(format!("set:{cid}={val}"));
                                if cid == "model" {
                                    cur_model = val.to_string();
                                } else if cid == "mode" {
                                    cur_mode = val.to_string();
                                }
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({
                                        "configOptions": build_config_options(&cur_model, &cur_mode)
                                    }),
                                )
                                .await;
                            }
                            Some("session/prompt") => {
                                prompt_idx += 1;
                                rpc_trace
                                    .lock()
                                    .unwrap()
                                    .push(format!("prompt:{prompt_idx}"));
                                if prompt_idx == 2 && fail_second_prompt.load(Ordering::SeqCst) {
                                    write_rpc_err(
                                        &mut server_write,
                                        &frame.id,
                                        -32000,
                                        "upstream turn failure",
                                    )
                                    .await;
                                } else {
                                    write_rpc_ok(
                                        &mut server_write,
                                        &frame.id,
                                        json!({ "stopReason": "end_turn" }),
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

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 0,
            ..EngineConfig::default()
        },
        Arc::new(ConfigRestoreFactory {
            rpc_trace: Arc::clone(&rpc_trace),
            fail_second_prompt: Arc::clone(&fail_second_prompt),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t6-c",
        "session.create",
        json!({ "sessionId": "s-cfg", "agentId": "agy", "workspacePath": "/workspace/demo-app" }),
    )
    .await;

    // 1. Normal completion restores single-turn config overrides.
    let p1 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t6-p1",
        "prompt.send",
        json!({
            "sessionId": "s-cfg",
            "prompt": "plan once",
            "configOverrides": { "mode": "plan", "model": "m-temp" },
            "restoreConfigAfterTurn": { "mode": "code", "model": "m-base" }
        }),
    )
    .await;
    assert_eq!(p1.payload["detail"], "accepted");
    wait_status(&mut rx, "s-cfg", "idle", "t6-p1-idle").await;

    assert_eq!(
        rpc_trace.lock().unwrap().as_slice(),
        &[
            "set:mode=plan",
            "set:model=m-temp",
            "prompt:1",
            "set:mode=code",
            "set:model=m-base",
        ]
    );
    let snap1 = fetch_snapshot(&engine, &mut rx, "t6-snap1", "s-cfg").await;
    assert_eq!(snap1["header"]["currentModelId"], "m-base");
    assert_eq!(snap1["header"]["currentModeId"], "code");

    // 2. Failed turn ALSO restores single-turn config overrides before settling to Error.
    rpc_trace.lock().unwrap().clear();
    let p2 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t6-p2",
        "prompt.send",
        json!({
            "sessionId": "s-cfg",
            "prompt": "failing override turn",
            "configOverrides": { "mode": "plan", "model": "m-temp" },
            "restoreConfigAfterTurn": { "mode": "code", "model": "m-base" }
        }),
    )
    .await;
    assert_eq!(p2.payload["detail"], "accepted");
    wait_status(&mut rx, "s-cfg", "error", "t6-p2-error").await;

    assert_eq!(
        rpc_trace.lock().unwrap().as_slice(),
        &[
            "set:mode=plan",
            "set:model=m-temp",
            "prompt:2",
            "set:mode=code",
            "set:model=m-base",
        ]
    );
    let snap2 = fetch_snapshot(&engine, &mut rx, "t6-snap2", "s-cfg").await;
    assert_eq!(snap2["header"]["status"], "error");
    assert_eq!(snap2["header"]["currentModelId"], "m-base");
    assert_eq!(snap2["header"]["currentModeId"], "code");

    engine.shutdown().await;
}

// ---------------------------------------------------------------------------
// T7: Engine-layer `handle_send_to_session` guards & `waitForTurn` contract
//
// Scope note: `mcp_contract.rs` only exercises the MCP router ingress layer for
// `cycle_detected` / `max_depth_exceeded`. This test covers the engine-layer
// `AcpdEngine::handle_send_to_session` handler (`orchestration.send_to_session`),
// including depth/cycle/not-found/permission-escalation guards, `waitForTurn=true`
// busy rejection (`session_busy`), and completion push (`orchestration.send_to_session.result`).
// ---------------------------------------------------------------------------

#[tokio::test]
async fn engine_send_to_session_guards_wait_for_turn_busy_and_result_push() {
    let turn_entered = Arc::new(Notify::new());
    let turn_release = Arc::new(Notify::new());
    let hold_next = Arc::new(AtomicBool::new(false));
    let gate_chunk = Arc::new(AtomicBool::new(false));
    let chunk_ingested = Arc::new(Notify::new());

    struct SendToSessionFactory {
        turn_entered: Arc<Notify>,
        turn_release: Arc<Notify>,
        hold_next: Arc<AtomicBool>,
        gate_chunk: Arc<AtomicBool>,
        chunk_ingested: Arc<Notify>,
    }

    impl AgentTransportFactory for SendToSessionFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let turn_entered = Arc::clone(&self.turn_entered);
            let turn_release = Arc::clone(&self.turn_release);
            let hold_next = Arc::clone(&self.hold_next);
            let gate_chunk = Arc::clone(&self.gate_chunk);
            let chunk_ingested = Arc::clone(&self.chunk_ingested);
            Box::pin(async move {
                let (client_read, server_write) = tokio::io::duplex(32 * 1024);
                let (server_read, client_write) = tokio::io::duplex(32 * 1024);
                let server_write = Arc::new(tokio::sync::Mutex::new(server_write));

                tokio::spawn(async move {
                    let mut reader = BufReader::new(server_read);
                    let mut line = String::new();
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let Ok(frame) = serde_json::from_str::<JsonRpcFrame>(line.trim()) else {
                            line.clear();
                            continue;
                        };
                        line.clear();
                        match frame.method.as_deref() {
                            Some("initialize") => {
                                let mut w = server_write.lock().await;
                                write_rpc_ok(
                                    &mut w,
                                    &frame.id,
                                    json!({
                                        "protocolVersion": 1,
                                        "agentCapabilities": { "loadSession": false },
                                        "agentInfo": { "name": "DelegationMock", "version": "1.0.0" }
                                    }),
                                )
                                .await;
                            }
                            Some("session/new") => {
                                let mut w = server_write.lock().await;
                                write_rpc_ok(
                                    &mut w,
                                    &frame.id,
                                    json!({ "sessionId": "acp-deleg-1" }),
                                )
                                .await;
                            }
                            Some("session/prompt") => {
                                let text = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p["prompt"][0]["text"].as_str())
                                    .unwrap_or("")
                                    .to_string();
                                let should_hold = hold_next.swap(false, Ordering::SeqCst);
                                let should_gate_chunk = gate_chunk.swap(false, Ordering::SeqCst);
                                let w = Arc::clone(&server_write);
                                let entered = Arc::clone(&turn_entered);
                                let release = Arc::clone(&turn_release);
                                let chunk_ok = Arc::clone(&chunk_ingested);
                                let fid = frame.id.clone();
                                tokio::spawn(async move {
                                    if should_hold {
                                        entered.notify_one();
                                        release.notified().await;
                                    }
                                    {
                                        let mut guard = w.lock().await;
                                        write_session_update(
                                            &mut guard,
                                            "acp-deleg-1",
                                            json!({
                                                "sessionUpdate": "agent_message_chunk",
                                                "content": { "type": "text", "text": format!("delegated-reply:{text}") }
                                            }),
                                        )
                                        .await;
                                    }
                                    if should_gate_chunk {
                                        chunk_ok.notified().await;
                                    }
                                    let mut guard = w.lock().await;
                                    write_rpc_ok(
                                        &mut guard,
                                        &fid,
                                        json!({ "stopReason": "end_turn" }),
                                    )
                                    .await;
                                });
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

    let mut runtime = RuntimeConfig::default();
    runtime.limits.max_delegation_depth = 3;
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-engine-t7".into(),
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 0,
            runtime,
            ..EngineConfig::default()
        },
        Arc::new(SendToSessionFactory {
            turn_entered: Arc::clone(&turn_entered),
            turn_release: Arc::clone(&turn_release),
            hold_next: Arc::clone(&hold_next),
            gate_chunk: Arc::clone(&gate_chunk),
            chunk_ingested: Arc::clone(&chunk_ingested),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t7-create-caller",
        "session.create",
        json!({
            "sessionId": "s-caller",
            "agentId": "agy",
            "workspacePath": "/workspace/demo-app",
            "bypassPermissions": false
        }),
    )
    .await;
    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t7-create-target",
        "session.create",
        json!({
            "sessionId": "s-target",
            "agentId": "agy",
            "workspacePath": "/workspace/demo-app"
        }),
    )
    .await;

    // 1. Engine-layer `max_depth_exceeded` guard.
    let depth_err = send_and_wait_reply(
        &engine,
        &mut rx,
        "t7-depth",
        "orchestration.send_to_session",
        json!({
            "sessionId": "s-target",
            "prompt": "too deep",
            "delegationChain": ["s-0", "s-1", "s-2"]
        }),
    )
    .await;
    assert_eq!(depth_err.message_type, "error");
    assert_eq!(depth_err.payload["code"], "max_depth_exceeded");

    // 2. Engine-layer `cycle_detected` guard.
    let cycle_err = send_and_wait_reply(
        &engine,
        &mut rx,
        "t7-cycle",
        "orchestration.send_to_session",
        json!({
            "sessionId": "s-target",
            "prompt": "cyclic",
            "delegationChain": ["s-caller", "s-target"]
        }),
    )
    .await;
    assert_eq!(cycle_err.message_type, "error");
    assert_eq!(cycle_err.payload["code"], "cycle_detected");

    // 3. Engine-layer `session_not_found` guard.
    let missing_err = send_and_wait_reply(
        &engine,
        &mut rx,
        "t7-missing",
        "orchestration.send_to_session",
        json!({
            "sessionId": "s-does-not-exist",
            "prompt": "hello"
        }),
    )
    .await;
    assert_eq!(missing_err.message_type, "error");
    assert_eq!(missing_err.payload["code"], "session_not_found");

    // 4. Engine-layer `permission_escalation_denied` on implicit child creation from non-bypass caller.
    let esc_err = send_and_wait_reply(
        &engine,
        &mut rx,
        "t7-escalate",
        "orchestration.send_to_session",
        json!({
            "callerNodeId": "node-engine-t7",
            "callerSessionId": "s-caller",
            "workspacePath": "/workspace/demo-app",
            "agentId": "agy",
            "bypassPermissions": true,
            "prompt": "try escalate"
        }),
    )
    .await;
    assert_eq!(esc_err.message_type, "error");
    assert_eq!(esc_err.payload["code"], "permission_escalation_denied");

    // 5. `waitForTurn=true` while target is busy MUST reject with `session_busy` (not enqueue).
    hold_next.store(true, Ordering::SeqCst);
    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t7-busy-start",
        "prompt.send",
        json!({ "sessionId": "s-target", "prompt": "occupy target" }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(3), turn_entered.notified())
        .await
        .expect("target turn running");

    let busy_err = send_and_wait_reply(
        &engine,
        &mut rx,
        "t7-wait-busy",
        "orchestration.send_to_session",
        json!({
            "sessionId": "s-target",
            "prompt": "sync probe while busy",
            "waitForTurn": true,
            "callerNodeId": "node-caller-remote",
            "callerSessionId": "s-caller"
        }),
    )
    .await;
    assert_eq!(busy_err.message_type, "error");
    assert_eq!(busy_err.payload["code"], "session_busy");

    let snap_busy = fetch_snapshot(&engine, &mut rx, "t7-snap-busy", "s-target").await;
    assert!(snap_busy["queuedPrompts"]
        .as_array()
        .map_or(true, Vec::is_empty));

    // Release occupying turn so target settles to Idle.
    turn_release.notify_one();
    wait_status(&mut rx, "s-target", "idle", "t7-target-idle").await;

    // 6. `waitForTurn=true` on idle target runs turn and pushes `orchestration.send_to_session.result`.
    gate_chunk.store(true, Ordering::SeqCst);
    engine
        .handle_envelope(Envelope::new(
            "t7-wait-ok",
            "orchestration.send_to_session",
            now_rfc3339(),
            json!({
                "sessionId": "s-target",
                "prompt": "sync probe on idle",
                "waitForTurn": true,
                "callerNodeId": "node-caller-remote",
                "callerSessionId": "s-caller",
                "delegationChain": ["s-caller"]
            }),
        ))
        .await;
    let _ = recv_matching(&mut rx, "t7-chunk-ingested", |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == "s-target"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|op| {
                    (op["op"] == "entry_append" || op["op"] == "entry_update")
                        && op["entry"]["type"] == "assistant_message"
                        && op["entry"]["text"]
                            .as_str()
                            .is_some_and(|t| t.contains("delegated-reply:sync probe on idle"))
                })
            })
    })
    .await;
    chunk_ingested.notify_one();
    let res_env = recv_matching(&mut rx, "corr:t7-wait-ok", |e| {
        e.correlation_id.as_deref() == Some("t7-wait-ok")
    })
    .await;
    assert_eq!(res_env.message_type, "orchestration.send_to_session.result");
    assert_eq!(res_env.node_id.as_deref(), Some("node-caller-remote"));
    assert_eq!(res_env.payload["ok"], true);
    assert_eq!(res_env.payload["sessionId"], "s-target");
    assert_eq!(
        res_env.payload["assistantText"],
        "delegated-reply:sync probe on idle"
    );

    engine.shutdown().await;
}

// ---------------------------------------------------------------------------
// T8: External black-box panic triggering real RAII `TurnGuard::drop` & `CompactionGuard::drop`
// ---------------------------------------------------------------------------

#[tokio::test]
async fn raii_turn_and_compaction_guards_recover_on_external_transport_panic() {
    struct PanicOnceTransportFactory {
        panic_first: Arc<AtomicBool>,
        connect_entered: Arc<Notify>,
        release_panic: Arc<Notify>,
        chunk_ingested: Arc<Notify>,
        connect_calls: Arc<AtomicUsize>,
    }

    impl AgentTransportFactory for PanicOnceTransportFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let should_panic = self.panic_first.swap(false, Ordering::SeqCst);
            let connect_entered = Arc::clone(&self.connect_entered);
            let release_panic = Arc::clone(&self.release_panic);
            let chunk_ingested = Arc::clone(&self.chunk_ingested);
            let call_num = self.connect_calls.fetch_add(1, Ordering::SeqCst) + 1;
            Box::pin(async move {
                if should_panic {
                    // Hold inside the real `run_prompt_turn` / `execute_session_compaction` task
                    // until the test queues a follow-up prompt, then panic so the stack unwinds
                    // directly through `TurnGuard::drop` / `CompactionGuard::drop`.
                    connect_entered.notify_one();
                    release_panic.notified().await;
                    panic!("simulated external transport factory panic");
                }
                let (client_read, mut server_write) = tokio::io::duplex(32 * 1024);
                let (server_read, client_write) = tokio::io::duplex(32 * 1024);

                tokio::spawn(async move {
                    let mut reader = BufReader::new(server_read);
                    let mut line = String::new();
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let Ok(frame) = serde_json::from_str::<JsonRpcFrame>(line.trim()) else {
                            line.clear();
                            continue;
                        };
                        line.clear();
                        match frame.method.as_deref() {
                            Some("initialize") => {
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({
                                        "protocolVersion": 1,
                                        "agentCapabilities": { "loadSession": false },
                                        "agentInfo": { "name": "PanicRecoveryMock", "version": "1.0.0" }
                                    }),
                                )
                                .await;
                            }
                            Some("session/new") => {
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({ "sessionId": format!("acp-recover-{call_num}") }),
                                )
                                .await;
                            }
                            Some("session/prompt") => {
                                let text = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p["prompt"][0]["text"].as_str())
                                    .unwrap_or("")
                                    .to_string();
                                write_session_update(
                                    &mut server_write,
                                    &format!("acp-recover-{call_num}"),
                                    json!({
                                        "sessionUpdate": "agent_message_chunk",
                                        "content": { "type": "text", "text": format!("recovered:{text}") }
                                    }),
                                )
                                .await;
                                chunk_ingested.notified().await;
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({ "stopReason": "end_turn" }),
                                )
                                .await;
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

    // --- Sub-scenario A: External panic during active turn -> `TurnGuard::drop` ---
    {
        let panic_first = Arc::new(AtomicBool::new(true));
        let connect_entered = Arc::new(Notify::new());
        let release_panic = Arc::new(Notify::new());
        let chunk_ingested = Arc::new(Notify::new());
        let connect_calls = Arc::new(AtomicUsize::new(0));
        let engine = AcpdEngine::with_transport_factory(
            EngineConfig {
                manifests: vec![fake_manifest("agy")],
                coalesce_window_ms: 0,
                ..EngineConfig::default()
            },
            Arc::new(PanicOnceTransportFactory {
                panic_first: Arc::clone(&panic_first),
                connect_entered: Arc::clone(&connect_entered),
                release_panic: Arc::clone(&release_panic),
                chunk_ingested: Arc::clone(&chunk_ingested),
                connect_calls: Arc::clone(&connect_calls),
            }),
        )
        .await
        .expect("engine");
        let mut rx = engine.subscribe_events();

        let _ = send_and_wait_reply(
            &engine,
            &mut rx,
            "t8-turn-c",
            "session.create",
            json!({ "sessionId": "s-turn-panic", "agentId": "agy", "workspacePath": "/workspace/demo-app" }),
        )
        .await;

        let p1 = send_and_wait_reply(
            &engine,
            &mut rx,
            "t8-turn-p1",
            "prompt.send",
            json!({ "sessionId": "s-turn-panic", "prompt": "trigger turn panic" }),
        )
        .await;
        assert_eq!(p1.payload["detail"], "accepted");
        tokio::time::timeout(Duration::from_secs(3), connect_entered.notified())
            .await
            .expect("turn connect entered");

        // Enqueue a follow-up prompt so we can assert TurnGuard pauses the FIFO queue ("error").
        let q1 = send_and_wait_reply(
            &engine,
            &mut rx,
            "t8-turn-q1",
            "prompt.send",
            json!({ "sessionId": "s-turn-panic", "prompt": "queued survivor" }),
        )
        .await;
        assert_eq!(q1.payload["detail"], "queued");

        release_panic.notify_one();
        wait_status(&mut rx, "s-turn-panic", "error", "t8-turn-guard-error").await;

        let snap_err = fetch_snapshot(&engine, &mut rx, "t8-turn-snap-err", "s-turn-panic").await;
        assert_eq!(snap_err["header"]["status"], "error");
        assert_eq!(snap_err["isQueuePaused"], true);
        assert_eq!(snap_err["queuePauseReason"], "error");
        assert_eq!(snap_err["queuedPrompts"].as_array().unwrap().len(), 1);

        // Session MUST recover cleanly and execute queued & fresh turns after TurnGuard recovery.
        let resume = send_and_wait_reply(
            &engine,
            &mut rx,
            "t8-turn-resume",
            "prompt.queue.control",
            json!({ "sessionId": "s-turn-panic", "action": "resume" }),
        )
        .await;
        assert_eq!(resume.message_type, "ack");
        let _ = recv_matching(&mut rx, "t8-turn-chunk-ingested", |e| {
            e.message_type == "session.delta"
                && e.payload["sessionId"] == "s-turn-panic"
                && e.payload["ops"].as_array().is_some_and(|ops| {
                    ops.iter().any(|op| {
                        (op["op"] == "entry_append" || op["op"] == "entry_update")
                            && op["entry"]["type"] == "assistant_message"
                            && op["entry"]["text"].as_str().is_some_and(|t| {
                                t.starts_with("recovered:") && t.ends_with("queued survivor")
                            })
                    })
                })
        })
        .await;
        chunk_ingested.notify_one();
        wait_status(&mut rx, "s-turn-panic", "idle", "t8-turn-recovered-idle").await;

        let snap_ok = fetch_snapshot(&engine, &mut rx, "t8-turn-snap-ok", "s-turn-panic").await;
        assert_eq!(snap_ok["header"]["status"], "idle");
        assert!(snap_ok["entries"].as_array().unwrap().iter().any(|e| {
            e["type"] == "assistant_message"
                && e["text"]
                    .as_str()
                    .is_some_and(|t| t.starts_with("recovered:") && t.ends_with("queued survivor"))
        }));
        assert_eq!(connect_calls.load(Ordering::SeqCst), 2);
        engine.shutdown().await;
    }

    // --- Sub-scenario B: External panic during active compaction -> `CompactionGuard::drop` ---
    {
        let panic_first = Arc::new(AtomicBool::new(true));
        let connect_entered = Arc::new(Notify::new());
        let release_panic = Arc::new(Notify::new());
        let chunk_ingested = Arc::new(Notify::new());
        let connect_calls = Arc::new(AtomicUsize::new(0));
        let engine = AcpdEngine::with_transport_factory(
            EngineConfig {
                manifests: vec![fake_manifest("agy")],
                coalesce_window_ms: 0,
                ..EngineConfig::default()
            },
            Arc::new(PanicOnceTransportFactory {
                panic_first: Arc::clone(&panic_first),
                connect_entered: Arc::clone(&connect_entered),
                release_panic: Arc::clone(&release_panic),
                chunk_ingested: Arc::clone(&chunk_ingested),
                connect_calls: Arc::clone(&connect_calls),
            }),
        )
        .await
        .expect("engine");
        let mut rx = engine.subscribe_events();

        let _ = send_and_wait_reply(
            &engine,
            &mut rx,
            "t8-cmp-c",
            "session.create",
            json!({ "sessionId": "s-cmp-panic", "agentId": "agy", "workspacePath": "/workspace/demo-app" }),
        )
        .await;

        let cmp_ack = send_and_wait_reply(
            &engine,
            &mut rx,
            "t8-cmp-start",
            "session.compact",
            json!({ "sessionId": "s-cmp-panic" }),
        )
        .await;
        assert_eq!(cmp_ack.message_type, "ack");
        assert_eq!(cmp_ack.payload["detail"], "compaction_started");
        tokio::time::timeout(Duration::from_secs(3), connect_entered.notified())
            .await
            .expect("compaction connect entered");

        // Enqueue a prompt while compaction holds the session lock.
        let q_ack = send_and_wait_reply(
            &engine,
            &mut rx,
            "t8-cmp-q1",
            "prompt.send",
            json!({ "sessionId": "s-cmp-panic", "prompt": "queued during compaction" }),
        )
        .await;
        assert_eq!(q_ack.payload["detail"], "queued");

        release_panic.notify_one();
        wait_status(&mut rx, "s-cmp-panic", "error", "t8-cmp-guard-error").await;

        let snap_err = fetch_snapshot(&engine, &mut rx, "t8-cmp-snap-err", "s-cmp-panic").await;
        assert_eq!(snap_err["header"]["status"], "error");
        assert!(!snap_err["usage"]["compactionInProgress"]
            .as_bool()
            .unwrap_or(false));
        assert_eq!(snap_err["isQueuePaused"], true);
        assert_eq!(snap_err["queuePauseReason"], "error");
        assert_eq!(snap_err["queuedPrompts"].as_array().unwrap().len(), 1);

        // Compaction lock is released; resuming queue and running a new prompt both succeed.
        let resume = send_and_wait_reply(
            &engine,
            &mut rx,
            "t8-cmp-resume",
            "prompt.queue.control",
            json!({ "sessionId": "s-cmp-panic", "action": "resume" }),
        )
        .await;
        assert_eq!(resume.message_type, "ack");
        let _ = recv_matching(&mut rx, "t8-cmp-chunk-ingested", |e| {
            e.message_type == "session.delta"
                && e.payload["sessionId"] == "s-cmp-panic"
                && e.payload["ops"].as_array().is_some_and(|ops| {
                    ops.iter().any(|op| {
                        (op["op"] == "entry_append" || op["op"] == "entry_update")
                            && op["entry"]["type"] == "assistant_message"
                            && op["entry"]["text"].as_str().is_some_and(|t| {
                                t.starts_with("recovered:")
                                    && t.ends_with("queued during compaction")
                            })
                    })
                })
        })
        .await;
        chunk_ingested.notify_one();
        wait_status(&mut rx, "s-cmp-panic", "idle", "t8-cmp-recovered-idle").await;

        let snap_ok = fetch_snapshot(&engine, &mut rx, "t8-cmp-snap-ok", "s-cmp-panic").await;
        assert_eq!(snap_ok["header"]["status"], "idle");
        assert!(snap_ok["entries"].as_array().unwrap().iter().any(|e| {
            e["type"] == "assistant_message"
                && e["text"].as_str().is_some_and(|t| {
                    t.starts_with("recovered:") && t.ends_with("queued during compaction")
                })
        }));
        assert_eq!(connect_calls.load(Ordering::SeqCst), 2);
        engine.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// T9: External stale cancel watchdog must NOT clobber a subsequent turn's connection or approval
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn stale_cancel_watchdog_does_not_clobber_subsequent_turn_connection_or_approval() {
    let connect_count = Arc::new(AtomicUsize::new(0));
    let cancel_seen_count = Arc::new(AtomicUsize::new(0));
    let turn1_entered = Arc::new(Notify::new());
    let turn1_release = Arc::new(Notify::new());
    let second_cancel_received = Arc::new(Notify::new());
    let turn2_chunk_ingested = Arc::new(Notify::new());

    struct StaleWatchdogFactory {
        connect_count: Arc<AtomicUsize>,
        cancel_seen_count: Arc<AtomicUsize>,
        turn1_entered: Arc<Notify>,
        turn1_release: Arc<Notify>,
        second_cancel_received: Arc<Notify>,
        turn2_chunk_ingested: Arc<Notify>,
    }

    impl AgentTransportFactory for StaleWatchdogFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let conn_id = self.connect_count.fetch_add(1, Ordering::SeqCst) + 1;
            let cancel_seen_count = Arc::clone(&self.cancel_seen_count);
            let turn1_entered = Arc::clone(&self.turn1_entered);
            let turn1_release = Arc::clone(&self.turn1_release);
            let second_cancel_received = Arc::clone(&self.second_cancel_received);
            let turn2_chunk_ingested = Arc::clone(&self.turn2_chunk_ingested);
            Box::pin(async move {
                let (client_read, server_write) = tokio::io::duplex(32 * 1024);
                let (server_read, client_write) = tokio::io::duplex(32 * 1024);
                let server_write = Arc::new(tokio::sync::Mutex::new(server_write));
                let perm_reply_tx: Arc<tokio::sync::Mutex<Option<oneshot::Sender<Value>>>> =
                    Arc::new(tokio::sync::Mutex::new(None));

                tokio::spawn(async move {
                    let mut reader = BufReader::new(server_read);
                    let mut line = String::new();
                    let mut prompt_idx = 0usize;
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let Ok(frame) = serde_json::from_str::<JsonRpcFrame>(line.trim()) else {
                            line.clear();
                            continue;
                        };
                        line.clear();
                        if frame.method.is_none()
                            && frame.id == Some(crate::acp::JsonRpcId::Int(9909))
                        {
                            if let Some(tx) = perm_reply_tx.lock().await.take() {
                                let _ = tx.send(frame.result.unwrap_or(Value::Null));
                            }
                            continue;
                        }
                        match frame.method.as_deref() {
                            Some("initialize") => {
                                let mut w = server_write.lock().await;
                                write_rpc_ok(
                                    &mut w,
                                    &frame.id,
                                    json!({
                                        "protocolVersion": 1,
                                        "agentCapabilities": { "loadSession": false },
                                        "agentInfo": { "name": "WatchdogMock", "version": "1.0.0" }
                                    }),
                                )
                                .await;
                            }
                            Some("session/new") => {
                                let mut w = server_write.lock().await;
                                write_rpc_ok(
                                    &mut w,
                                    &frame.id,
                                    json!({ "sessionId": format!("acp-wd-{conn_id}") }),
                                )
                                .await;
                            }
                            Some("session/cancel") => {
                                let seen = cancel_seen_count.fetch_add(1, Ordering::SeqCst) + 1;
                                if seen == 2 {
                                    second_cancel_received.notify_one();
                                }
                            }
                            Some("session/prompt") => {
                                prompt_idx += 1;
                                let w = Arc::clone(&server_write);
                                let fid = frame.id.clone();
                                match prompt_idx {
                                    1 => {
                                        // Warmup turn: establish live hot connection.
                                        let mut guard = w.lock().await;
                                        write_rpc_ok(
                                            &mut guard,
                                            &fid,
                                            json!({ "stopReason": "end_turn" }),
                                        )
                                        .await;
                                    }
                                    2 => {
                                        // Stuck Turn 1: waits until test arms the stale cancel
                                        // watchdog via a 2nd `prompt.cancel` and releases it.
                                        let entered = Arc::clone(&turn1_entered);
                                        let release = Arc::clone(&turn1_release);
                                        tokio::spawn(async move {
                                            entered.notify_one();
                                            release.notified().await;
                                            let mut guard = w.lock().await;
                                            write_rpc_ok(
                                                &mut guard,
                                                &fid,
                                                json!({ "stopReason": "cancelled" }),
                                            )
                                            .await;
                                        });
                                    }
                                    _ => {
                                        // Turn 2: requests interactive permission and waits for
                                        // approval while the stale Turn-1 watchdog fires.
                                        let (tx, rx_perm) = oneshot::channel();
                                        *perm_reply_tx.lock().await = Some(tx);
                                        let chunk_ok = Arc::clone(&turn2_chunk_ingested);
                                        tokio::spawn(async move {
                                            {
                                                let mut guard = w.lock().await;
                                                write_frame(
                                                    &mut guard,
                                                    &json!({
                                                        "jsonrpc": "2.0",
                                                        "id": 9909,
                                                        "method": "session/request_permission",
                                                        "params": {
                                                            "sessionId": format!("acp-wd-{conn_id}"),
                                                            "toolCall": {
                                                                "toolCallId": "tc-wd-turn2",
                                                                "title": "Protected Turn 2 approval",
                                                                "kind": "execute"
                                                            },
                                                            "options": [
                                                                { "optionId": "allow_once", "name": "Allow", "kind": "allow_once" }
                                                            ]
                                                        }
                                                    }),
                                                )
                                                .await;
                                            }
                                            let outcome = rx_perm.await.unwrap_or(Value::Null);
                                            assert_eq!(
                                                outcome["outcome"]["optionId"], "allow_once",
                                                "Turn 2 approval must NOT be cancelled by stale watchdog"
                                            );
                                            {
                                                let mut guard = w.lock().await;
                                                write_session_update(
                                                    &mut guard,
                                                    &format!("acp-wd-{conn_id}"),
                                                    json!({
                                                        "sessionUpdate": "agent_message_chunk",
                                                        "content": { "type": "text", "text": "Turn 2 survived stale watchdog" }
                                                    }),
                                                )
                                                .await;
                                            }
                                            chunk_ok.notified().await;
                                            let mut guard = w.lock().await;
                                            write_rpc_ok(
                                                &mut guard,
                                                &fid,
                                                json!({ "stopReason": "end_turn" }),
                                            )
                                            .await;
                                        });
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

    let mut runtime = RuntimeConfig::default();
    runtime.timeouts.cancel_grace = Duration::from_secs(2);
    runtime.timeouts.control_rpc = Duration::from_secs(30);
    runtime.idle_reaper.enabled = false;

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 0,
            runtime,
            ..EngineConfig::default()
        },
        Arc::new(StaleWatchdogFactory {
            connect_count: Arc::clone(&connect_count),
            cancel_seen_count: Arc::clone(&cancel_seen_count),
            turn1_entered: Arc::clone(&turn1_entered),
            turn1_release: Arc::clone(&turn1_release),
            second_cancel_received: Arc::clone(&second_cancel_received),
            turn2_chunk_ingested: Arc::clone(&turn2_chunk_ingested),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t9-c",
        "session.create",
        json!({ "sessionId": "s-stale-wd", "agentId": "agy", "workspacePath": "/workspace/demo-app" }),
    )
    .await;

    // 1. Warmup turn establishes a single live connection (`connect_count == 1`).
    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t9-warm",
        "prompt.send",
        json!({ "sessionId": "s-stale-wd", "prompt": "warmup" }),
    )
    .await;
    wait_status(&mut rx, "s-stale-wd", "idle", "t9-warm-idle").await;
    assert_eq!(connect_count.load(Ordering::SeqCst), 1);

    // 2. Start stuck Turn 1 on the hot connection.
    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t9-p1",
        "prompt.send",
        json!({ "sessionId": "s-stale-wd", "prompt": "stuck turn 1" }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(3), turn1_entered.notified())
        .await
        .expect("turn 1 entered");

    // 3. 1st `prompt.cancel` consumes `active_turn_cancel` and delivers `UserCancelled`.
    //    2nd `prompt.cancel` while Turn 1 is still active sees `!delivered_to_waiter && has_live`
    //    and externally arms the real `cancel_grace` (2s) watchdog for Turn 1's generation.
    let c1 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t9-cancel-1",
        "prompt.cancel",
        json!({ "sessionId": "s-stale-wd" }),
    )
    .await;
    assert_eq!(c1.message_type, "ack");

    let c2 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t9-cancel-2",
        "prompt.cancel",
        json!({ "sessionId": "s-stale-wd" }),
    )
    .await;
    assert_eq!(c2.message_type, "ack");
    tokio::time::timeout(Duration::from_secs(3), second_cancel_received.notified())
        .await
        .expect("2nd session/cancel delivered");

    // 4. Release Turn 1 cooperatively so it settles to Idle (bumping generation) well before 2s.
    turn1_release.notify_one();
    wait_status(&mut rx, "s-stale-wd", "idle", "t9-turn1-cancelled-idle").await;

    // 5. Immediately start Turn 2 on the SAME live connection and wait for its pending approval.
    let p2 = send_and_wait_reply(
        &engine,
        &mut rx,
        "t9-p2",
        "prompt.send",
        json!({ "sessionId": "s-stale-wd", "prompt": "fresh turn 2" }),
    )
    .await;
    assert_eq!(p2.payload["detail"], "accepted");

    let approval = recv_matching(&mut rx, "t9-turn2-approval", |e| {
        e.message_type == "approval.requested" && e.payload["sessionId"] == "s-stale-wd"
    })
    .await;
    let approval_id = approval.payload["approvalId"].as_str().unwrap().to_string();

    // 6. Deterministically advance Tokio virtual clock past `cancel_grace` (2s) so the stale
    //    Turn-1 watchdog wakes and executes `force_settle_cancelled_if_unchanged`.
    tokio::time::advance(Duration::from_secs(3)).await;
    tokio::task::yield_now().await;

    // Verify Turn 2's connection and pending approval were completely untouched.
    while let Ok(ev) = rx.try_recv() {
        if ev.message_type == "approval.resolved"
            && ev.payload["approvalId"].as_str() == Some(approval_id.as_str())
        {
            panic!("stale cancel watchdog must NOT cancel Turn 2's pending approval");
        }
    }

    let snap_mid = fetch_snapshot(&engine, &mut rx, "t9-snap-mid", "s-stale-wd").await;
    assert_eq!(snap_mid["header"]["status"], "needs_permission");
    assert_eq!(snap_mid["header"]["hasPendingPermission"], true);
    assert_eq!(connect_count.load(Ordering::SeqCst), 1);

    // 7. Approve Turn 2 -> completes cleanly on the exact same live connection (no reconnect).
    let approve = send_and_wait_reply(
        &engine,
        &mut rx,
        "t9-approve",
        "approval.decide",
        json!({
            "approvalId": approval_id,
            "sessionId": "s-stale-wd",
            "outcome": { "kind": "permission_selected", "optionId": "allow_once" }
        }),
    )
    .await;
    assert_eq!(approve.message_type, "approval.resolved");
    let _ = recv_matching(&mut rx, "t9-turn2-chunk-ingested", |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == "s-stale-wd"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|op| {
                    (op["op"] == "entry_append" || op["op"] == "entry_update")
                        && op["entry"]["type"] == "assistant_message"
                        && op["entry"]["text"] == "Turn 2 survived stale watchdog"
                })
            })
    })
    .await;
    turn2_chunk_ingested.notify_one();
    wait_status(&mut rx, "s-stale-wd", "idle", "t9-turn2-idle").await;

    assert_eq!(
        connect_count.load(Ordering::SeqCst),
        1,
        "stale cancel watchdog must NOT detach Turn 2's live connection"
    );
    let snap_done = fetch_snapshot(&engine, &mut rx, "t9-snap-done", "s-stale-wd").await;
    assert!(snap_done["entries"].as_array().unwrap().iter().any(|e| {
        e["type"] == "assistant_message" && e["text"] == "Turn 2 survived stale watchdog"
    }));

    engine.shutdown().await;
}

// ---------------------------------------------------------------------------
// T10: Compact guardrails (`Connecting` busy, foreground tool boundary deferral)
//      + `build_blocks_from_attachments` full attachment kinds matrix
// ---------------------------------------------------------------------------

struct TempFileGuard(std::path::PathBuf);

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[tokio::test]
async fn compact_guardrails_and_attachment_kinds_matrix() {
    let connect_entered = Arc::new(Notify::new());
    let connect_release = Arc::new(Notify::new());
    let fg_tool_started = Arc::new(Notify::new());
    let finish_fg_tool = Arc::new(Notify::new());
    let cancel_count = Arc::new(AtomicUsize::new(0));
    let compact_count = Arc::new(AtomicUsize::new(0));
    let hold_first_connect = Arc::new(AtomicBool::new(true));

    struct CompactGuardrailFactory {
        connect_entered: Arc<Notify>,
        connect_release: Arc<Notify>,
        fg_tool_started: Arc<Notify>,
        finish_fg_tool: Arc<Notify>,
        cancel_count: Arc<AtomicUsize>,
        compact_count: Arc<AtomicUsize>,
        hold_first_connect: Arc<AtomicBool>,
    }

    impl AgentTransportFactory for CompactGuardrailFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let connect_entered = Arc::clone(&self.connect_entered);
            let connect_release = Arc::clone(&self.connect_release);
            let fg_tool_started = Arc::clone(&self.fg_tool_started);
            let finish_fg_tool = Arc::clone(&self.finish_fg_tool);
            let cancel_count = Arc::clone(&self.cancel_count);
            let compact_count = Arc::clone(&self.compact_count);
            let should_hold_connect = self.hold_first_connect.swap(false, Ordering::SeqCst);
            Box::pin(async move {
                if should_hold_connect {
                    connect_entered.notify_one();
                    connect_release.notified().await;
                }
                let (client_read, server_write) = tokio::io::duplex(64 * 1024);
                let (server_read, client_write) = tokio::io::duplex(64 * 1024);
                let server_write = Arc::new(tokio::sync::Mutex::new(server_write));
                let cancel_tx_slot: Arc<tokio::sync::Mutex<Option<oneshot::Sender<()>>>> =
                    Arc::new(tokio::sync::Mutex::new(None));

                tokio::spawn(async move {
                    let mut reader = BufReader::new(server_read);
                    let mut line = String::new();
                    let mut prompt_idx = 0usize;
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let Ok(frame) = serde_json::from_str::<JsonRpcFrame>(line.trim()) else {
                            line.clear();
                            continue;
                        };
                        line.clear();
                        match frame.method.as_deref() {
                            Some("initialize") => {
                                let mut w = server_write.lock().await;
                                write_rpc_ok(
                                    &mut w,
                                    &frame.id,
                                    json!({
                                        "protocolVersion": 1,
                                        "agentCapabilities": {
                                            "loadSession": false,
                                            "sessionCapabilities": {
                                                "compact": { "method": "_polyglot/compact" }
                                            }
                                        },
                                        "agentInfo": { "name": "CompactGuardMock", "version": "1.0.0" }
                                    }),
                                )
                                .await;
                            }
                            Some("session/new") => {
                                let mut w = server_write.lock().await;
                                write_rpc_ok(&mut w, &frame.id, json!({ "sessionId": "acp-cg-1" }))
                                    .await;
                            }
                            Some("session/cancel") => {
                                cancel_count.fetch_add(1, Ordering::SeqCst);
                                if let Some(tx) = cancel_tx_slot.lock().await.take() {
                                    let _ = tx.send(());
                                }
                            }
                            Some("_polyglot/compact") => {
                                compact_count.fetch_add(1, Ordering::SeqCst);
                                let mut w = server_write.lock().await;
                                write_rpc_ok(
                                    &mut w,
                                    &frame.id,
                                    json!({ "summary": "Compacted cleanly at tool boundary." }),
                                )
                                .await;
                            }
                            Some("session/prompt") => {
                                prompt_idx += 1;
                                let w = Arc::clone(&server_write);
                                let fid = frame.id.clone();
                                if prompt_idx == 1 {
                                    let mut guard = w.lock().await;
                                    write_rpc_ok(
                                        &mut guard,
                                        &fid,
                                        json!({ "stopReason": "end_turn" }),
                                    )
                                    .await;
                                } else {
                                    let started = Arc::clone(&fg_tool_started);
                                    let finish_fg = Arc::clone(&finish_fg_tool);
                                    let cslot = Arc::clone(&cancel_tx_slot);
                                    tokio::spawn(async move {
                                        let (tx, rx_cancel) = oneshot::channel();
                                        *cslot.lock().await = Some(tx);
                                        {
                                            let mut guard = w.lock().await;
                                            write_session_update(
                                                &mut guard,
                                                "acp-cg-1",
                                                json!({
                                                    "sessionUpdate": "tool_call",
                                                    "toolCallId": "tc-fg-boundary",
                                                    "title": "Run build step",
                                                    "kind": "execute",
                                                    "status": "in_progress"
                                                }),
                                            )
                                            .await;
                                        }
                                        started.notify_one();
                                        finish_fg.notified().await;
                                        {
                                            let mut guard = w.lock().await;
                                            write_session_update(
                                                &mut guard,
                                                "acp-cg-1",
                                                json!({
                                                    "sessionUpdate": "tool_call_update",
                                                    "toolCallId": "tc-fg-boundary",
                                                    "status": "completed"
                                                }),
                                            )
                                            .await;
                                        }
                                        let _ = rx_cancel.await;
                                        let mut guard = w.lock().await;
                                        write_rpc_ok(
                                            &mut guard,
                                            &fid,
                                            json!({ "stopReason": "cancelled" }),
                                        )
                                        .await;
                                    });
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

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 0,
            ..EngineConfig::default()
        },
        Arc::new(CompactGuardrailFactory {
            connect_entered: Arc::clone(&connect_entered),
            connect_release: Arc::clone(&connect_release),
            fg_tool_started: Arc::clone(&fg_tool_started),
            finish_fg_tool: Arc::clone(&finish_fg_tool),
            cancel_count: Arc::clone(&cancel_count),
            compact_count: Arc::clone(&compact_count),
            hold_first_connect: Arc::clone(&hold_first_connect),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t10-c",
        "session.create",
        json!({ "sessionId": "s-cg", "agentId": "agy", "workspacePath": "/workspace/demo-app" }),
    )
    .await;

    // --- Part A: `Connecting` rejects `session.compact` with `session_busy` ---
    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t10-p1",
        "prompt.send",
        json!({ "sessionId": "s-cg", "prompt": "cold connect turn" }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(3), connect_entered.notified())
        .await
        .expect("connect entered");

    let busy_compact = send_and_wait_reply(
        &engine,
        &mut rx,
        "t10-cmp-connecting",
        "session.compact",
        json!({ "sessionId": "s-cg" }),
    )
    .await;
    assert_eq!(busy_compact.message_type, "error");
    assert_eq!(busy_compact.payload["code"], "session_busy");

    connect_release.notify_one();
    wait_status(&mut rx, "s-cg", "idle", "t10-p1-idle").await;

    // --- Part B: Running with active foreground tool defers `session/cancel` until tool completes ---
    let _ = send_and_wait_reply(
        &engine,
        &mut rx,
        "t10-p2",
        "prompt.send",
        json!({ "sessionId": "s-cg", "prompt": "turn with foreground tool" }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(3), fg_tool_started.notified())
        .await
        .expect("foreground tool emitted");
    // Wait until engine has ingested the foreground `tool_call` delta before issuing compact.
    let _ = recv_matching(&mut rx, "t10-fg-tool-ingested", |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == "s-cg"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|op| {
                    op["op"] == "entry_append"
                        && op["entry"]["type"] == "tool_call"
                        && op["entry"]["toolCallId"] == "tc-fg-boundary"
                })
            })
    })
    .await;

    let sched_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "t10-cmp-fg",
        "session.compact",
        json!({ "sessionId": "s-cg" }),
    )
    .await;
    assert_eq!(sched_ack.message_type, "ack");
    assert_eq!(sched_ack.payload["detail"], "compaction_scheduled");

    // Round-trip barrier confirms `session/cancel` was NOT sent early while foreground tool runs.
    let _ = fetch_snapshot(&engine, &mut rx, "t10-snap-before-boundary", "s-cg").await;
    assert_eq!(
        cancel_count.load(Ordering::SeqCst),
        0,
        "session/cancel must NOT fire while foreground tool is active"
    );
    assert_eq!(compact_count.load(Ordering::SeqCst), 0);

    // Complete foreground tool -> engine hits ToolBoundaryReached -> cancels turn -> compacts!
    finish_fg_tool.notify_one();

    // Wait for compaction milestone to reach `completed` and session to settle back to `idle`.
    let mut saw_compact_completed = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ev = rx.recv().await.expect("broadcast open");
            if ev.message_type == "session.delta" && ev.payload["sessionId"] == "s-cg" {
                if let Some(ops) = ev.payload["ops"].as_array() {
                    if ops.iter().any(|op| {
                        (op["op"] == "entry_update" || op["op"] == "entry_append")
                            && op["entry"]["type"] == "compaction"
                            && op["entry"]["status"] == "completed"
                    }) {
                        saw_compact_completed = true;
                    }
                    if saw_compact_completed
                        && ops
                            .iter()
                            .any(|op| op["op"] == "status_update" && op["status"] == "idle")
                    {
                        break;
                    }
                }
            }
        }
    })
    .await
    .expect("deferred compaction completed after foreground tool boundary");

    assert_eq!(cancel_count.load(Ordering::SeqCst), 1);
    assert_eq!(compact_count.load(Ordering::SeqCst), 1);
    let snap_after = fetch_snapshot(&engine, &mut rx, "t10-snap-after", "s-cg").await;
    let parsed_snap: SessionSnapshotEvent =
        serde_json::from_value(snap_after).expect("parse snapshot");
    assert!(parsed_snap.entries.iter().any(|e| matches!(
        e,
        TranscriptEntry::Compaction {
            status: CompactionStatus::Completed,
            summary: Some(s),
            ..
        } if s.contains("Compacted cleanly at tool boundary.")
    )));

    engine.shutdown().await;

    // --- Part C: `build_blocks_from_attachments` full attachment kinds matrix ---
    let png_bytes: Vec<u8> = vec![
        0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D,
    ];
    let png_b64 = crate::transfer::base64_encode(&png_bytes);

    // Prepare a small real PNG temp file and an oversized temp file to test inline vs ResourceLink.
    let tmp_dir = std::env::temp_dir();
    let uid = uuid::Uuid::new_v4().simple();
    let small_img_path = tmp_dir.join(format!("acpd-t10-small-{uid}.png"));
    let large_img_path = tmp_dir.join(format!("acpd-t10-large-{uid}.png"));
    std::fs::write(&small_img_path, &png_bytes).expect("write small temp png");
    let mut big_bytes = png_bytes.clone();
    big_bytes.resize(128, 0xAB);
    std::fs::write(&large_img_path, &big_bytes).expect("write large temp png");
    let _guard_small = TempFileGuard(small_img_path.clone());
    let _guard_large = TempFileGuard(large_img_path.clone());

    let raw_req = json!({
        "sessionId": "s-att-matrix",
        "prompt": "  Inspect all attachments  ",
        "attachments": [
            {
                "kind": "image",
                "displayName": "inline-sniff.jpg",
                "mimeType": "image/jpeg",
                "bytesBase64": format!("data:image/jpeg;base64,{png_b64}")
            },
            {
                "kind": "image",
                "displayName": "small-disk.png",
                "path": small_img_path.to_string_lossy(),
                "byteSize": png_bytes.len() as u64
            },
            {
                "kind": "image",
                "displayName": "large-disk.png",
                "path": large_img_path.to_string_lossy(),
                "byteSize": big_bytes.len() as u64
            },
            {
                "kind": "image",
                "displayName": "orphan-photo.png"
            },
            {
                "kind": "file",
                "displayName": "lib.rs",
                "path": "/workspace/demo-app/src/lib.rs",
                "relativePath": "src/lib.rs",
                "mimeType": "text/rust",
                "byteSize": 512
            },
            {
                "kind": "folder",
                "displayName": "src",
                "path": "/workspace/demo-app/src",
                "relativePath": "src"
            },
            {
                "kind": "quote",
                "displayName": "Turn 3",
                "sourceSessionId": "sess-origin",
                "sourceEntryId": "e-3",
                "turnIndex": 3,
                "agentId": "agy",
                "quotedText": "Important snippet",
                "comment": "Check invariant"
            },
            {
                "kind": "session",
                "displayName": "Design RFC",
                "sourceSessionId": "sess-rfc-1"
            },
            {
                "kind": "session",
                "displayName": "Unnamed Draft"
            }
        ]
    });
    let req: PromptSendRequest = serde_json::from_value(raw_req).expect("parse attachments req");
    // Cap inline image bytes at 64 so `small_img_path` (12B) inlines and `large_img_path` (128B)
    // degrades to `ResourceLink`.
    let blocks =
        build_blocks_from_attachments(&req.prompt, &req.attachments, 64, &HostPolicy::polyglot());

    // Expected order: [Text(notes + prompt), Image(inline), Image(small disk),
    // ResourceLink(large disk), ResourceLink(file), ResourceLink(folder)].
    assert_eq!(blocks.len(), 6);

    match &blocks[0] {
        ContentBlock::Text { text } => {
            assert!(text.contains("[Attached image: orphan-photo.png]"));
            assert!(text.contains(r#"session_id="sess-origin""#));
            assert!(text.contains(r#"entry_id="e-3""#));
            assert!(text.contains(r#"turn="3""#));
            assert!(text.contains(r#"agent="agy""#));
            assert!(text.contains("Important snippet"));
            assert!(text.contains("Comment: Check invariant"));
            assert!(text.contains("[Referenced Session: Design RFC (id=sess-rfc-1)]"));
            assert!(text.contains("[Referenced Session: Unnamed Draft]"));
            assert!(text.ends_with("Inspect all attachments"));
        }
        other => panic!("expected leading Text block, got {other:?}"),
    }

    match &blocks[1] {
        ContentBlock::Image {
            data,
            mime_type,
            uri,
        } => {
            assert_eq!(data, &png_b64);
            assert_eq!(
                mime_type, "image/png",
                "magic-byte sniffing must override declared image/jpeg"
            );
            assert!(uri.is_none());
        }
        other => panic!("expected inline Image block, got {other:?}"),
    }

    match &blocks[2] {
        ContentBlock::Image {
            data,
            mime_type,
            uri,
        } => {
            assert_eq!(data, &png_b64);
            assert_eq!(mime_type, "image/png");
            assert!(uri.as_deref().is_some_and(|u| u.starts_with("file://")));
        }
        other => panic!("expected disk-inlined Image block, got {other:?}"),
    }

    match &blocks[3] {
        ContentBlock::ResourceLink {
            name,
            description,
            mime_type,
            size,
            ..
        } => {
            assert_eq!(name, "large-disk.png");
            assert_eq!(description.as_deref(), Some("Staged image attachment"));
            assert_eq!(mime_type.as_deref(), Some("image/png"));
            assert_eq!(*size, Some(128));
        }
        other => panic!("expected oversized image ResourceLink, got {other:?}"),
    }

    match &blocks[4] {
        ContentBlock::ResourceLink {
            name,
            description,
            mime_type,
            size,
            ..
        } => {
            assert_eq!(name, "src/lib.rs");
            assert!(description.is_none());
            assert_eq!(mime_type.as_deref(), Some("text/rust"));
            assert_eq!(*size, Some(512));
        }
        other => panic!("expected File ResourceLink, got {other:?}"),
    }

    match &blocks[5] {
        ContentBlock::ResourceLink {
            name, description, ..
        } => {
            assert_eq!(name, "src");
            assert_eq!(description.as_deref(), Some("Workspace folder reference"));
        }
        other => panic!("expected Folder ResourceLink, got {other:?}"),
    }

    // Empty prompt with a pure file attachment produces only the ResourceLink (no empty Text block).
    let empty_prompt_req: PromptSendRequest = serde_json::from_value(json!({
        "sessionId": "s-att-empty",
        "prompt": "   ",
        "attachments": [
            { "kind": "file", "displayName": "README.md", "path": "/workspace/demo-app/README.md" }
        ]
    }))
    .expect("parse empty prompt req");
    let file_only_blocks = build_blocks_from_attachments(
        &empty_prompt_req.prompt,
        &empty_prompt_req.attachments,
        RuntimeLimits::default().max_inline_image_bytes,
        &HostPolicy::polyglot(),
    );
    assert_eq!(file_only_blocks.len(), 1);
    assert!(matches!(
        file_only_blocks[0],
        ContentBlock::ResourceLink { .. }
    ));
}

#[tokio::test]
async fn host_maintenance_turn_non_preemptive_queueing_timestamp_freeze_and_anti_loop() {
    let first_prompt_started = Arc::new(Notify::new());
    let release_first_prompt = Arc::new(Notify::new());
    let cancel_seen = Arc::new(AtomicBool::new(false));
    let seen_prompts: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));

    struct HostTurnFactory {
        first_prompt_started: Arc<Notify>,
        release_first_prompt: Arc<Notify>,
        cancel_seen: Arc<AtomicBool>,
        seen_prompts: Arc<StdMutex<Vec<String>>>,
    }

    impl AgentTransportFactory for HostTurnFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = crate::error::Result<ConnectedTransport>> + Send + 'a>>
        {
            let started = Arc::clone(&self.first_prompt_started);
            let release = Arc::clone(&self.release_first_prompt);
            let cancel_seen = Arc::clone(&self.cancel_seen);
            let seen_prompts = Arc::clone(&self.seen_prompts);
            Box::pin(async move {
                let (client_read, mut server_write) = tokio::io::duplex(64 * 1024);
                let (mut server_read, client_write) = tokio::io::duplex(64 * 1024);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut server_read);
                    let mut line = String::new();
                    loop {
                        line.clear();
                        let Ok(n) = reader.read_line(&mut line).await else {
                            break;
                        };
                        if n == 0 {
                            break;
                        }
                        let Ok(frame) = serde_json::from_str::<JsonRpcFrame>(&line) else {
                            continue;
                        };
                        let method = frame.method.as_deref().unwrap_or("");
                        if method == "session/cancel" {
                            cancel_seen.store(true, Ordering::SeqCst);
                            continue;
                        }
                        match method {
                            "initialize" => {
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({ "protocolVersion": 1 }),
                                )
                                .await;
                            }
                            "session/new" => {
                                write_rpc_ok(
                                    &mut server_write,
                                    &frame.id,
                                    json!({ "sessionId": "acp-host-turn-1" }),
                                )
                                .await;
                            }
                            "session/prompt" => {
                                let text = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p["prompt"][0]["text"].as_str())
                                    .unwrap_or("")
                                    .to_string();
                                let turn_no = {
                                    let mut guard = seen_prompts.lock().unwrap();
                                    guard.push(text.clone());
                                    guard.len()
                                };
                                if turn_no == 1 {
                                    started.notify_one();
                                    release.notified().await;
                                }
                                write_session_update(
                                    &mut server_write,
                                    "acp-host-turn-1",
                                    json!({
                                        "sessionUpdate": "agent_message_chunk",
                                        "content": { "type": "text", "text": format!("reply:{text}") }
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

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 0,
            ..EngineConfig::default()
        },
        Arc::new(HostTurnFactory {
            first_prompt_started: Arc::clone(&first_prompt_started),
            release_first_prompt: Arc::clone(&release_first_prompt),
            cancel_seen: Arc::clone(&cancel_seen),
            seen_prompts: Arc::clone(&seen_prompts),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    let create_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "ht-create",
        "session.create",
        json!({
            "sessionId": "s-host-turn",
            "agentId": "agy",
            "workspacePath": "/workspace/demo-app",
            "parentSessionId": "s-parent-ignored",
            "notifyParentOnComplete": true
        }),
    )
    .await;
    assert_eq!(create_ack.message_type, "ack");

    // 1. Start a foreground human prompt turn and wait until upstream receives it.
    let p1_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "ht-p1",
        "prompt.send",
        json!({
            "sessionId": "s-host-turn",
            "prompt": "human work"
        }),
    )
    .await;
    assert_eq!(p1_ack.payload["detail"], "accepted");
    tokio::time::timeout(Duration::from_secs(5), first_prompt_started.notified())
        .await
        .expect("first turn started");

    // 2. While the human turn is running, send a Host turn EVEN WITH `dispatchMode: "steer"`
    //    and `forceInterrupt: true`: ADR 0019 §2.4 requires it to FIFO-queue without preemption.
    let host_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "ht-p2",
        "prompt.send",
        json!({
            "sessionId": "s-host-turn",
            "prompt": "host distill",
            "dispatchMode": "steer",
            "forceInterrupt": true,
            "turnMeta": {
                "origin": "host",
                "presentation": "pill",
                "touchActivityTimestamp": false,
                "pillMeta": {
                    "label": "Distilled session notes",
                    "icon": "sparkle"
                }
            }
        }),
    )
    .await;
    assert_eq!(host_ack.message_type, "ack");
    assert_eq!(
        host_ack.payload["detail"], "queued",
        "host maintenance turn must FIFO-queue and never steer or force-interrupt an active turn"
    );
    assert!(
        !cancel_seen.load(Ordering::SeqCst),
        "host maintenance turn must never issue upstream session/cancel"
    );

    // 3. Release the human turn; capture its settled `updatedAt` before/after the queued host turn.
    release_first_prompt.notify_one();
    // Wait until both turns have completed (2 prompts seen upstream and session returns to idle).
    let mut idle_count = 0usize;
    let mut child_completed_count = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let ev = tokio::time::timeout(rem, rx.recv())
            .await
            .expect("timed out waiting for host turn drain")
            .expect("rx open");
        if ev.message_type == "orchestration.child_completed" {
            child_completed_count += 1;
        }
        if ev.message_type == "session.delta" && ev.payload["sessionId"] == "s-host-turn" {
            if let Some(ops) = ev.payload["ops"].as_array() {
                for op in ops {
                    if op["op"] == "status_update" && op["status"] == "idle" {
                        idle_count += 1;
                    }
                }
            }
        }
        if idle_count >= 2 {
            break;
        }
    }

    assert_eq!(
        seen_prompts.lock().unwrap().as_slice(),
        &["human work", "host distill"]
    );
    assert_eq!(
        child_completed_count, 1,
        "only the human turn should emit orchestration.child_completed; host turn must not"
    );

    // Verify all entries of the host turn carry the resolved `hostTurnId` matching its UserPrompt.
    let snap = fetch_snapshot(&engine, &mut rx, "ht-snap", "s-host-turn").await;
    let entries = snap["entries"].as_array().expect("entries array");
    assert_eq!(entries.len(), 4);
    assert!(entries[0].get("turnMeta").is_none());
    assert!(entries[1].get("turnMeta").is_none());
    let host_user_id = entries[2]["id"].as_str().expect("host user id");
    assert_eq!(entries[2]["turnMeta"]["origin"], "host");
    assert_eq!(entries[2]["turnMeta"]["hostTurnId"], host_user_id);
    assert_eq!(entries[3]["turnMeta"]["origin"], "host");
    assert_eq!(entries[3]["turnMeta"]["hostTurnId"], host_user_id);

    // Verify `header.updatedAt` was NOT advanced by the host maintenance turn (matches the
    // human turn's AssistantMessage timestamp rather than the later host AssistantMessage).
    let updated_at_before_next_host = snap["header"]["updatedAt"]
        .as_str()
        .expect("updatedAt")
        .to_string();
    let host_only_ack = send_and_wait_reply(
        &engine,
        &mut rx,
        "ht-p3",
        "prompt.send",
        json!({
            "sessionId": "s-host-turn",
            "prompt": "host second maintenance",
            "turnMeta": {
                "origin": "host",
                "touchActivityTimestamp": false
            }
        }),
    )
    .await;
    assert_eq!(host_only_ack.payload["detail"], "accepted");
    wait_status(&mut rx, "s-host-turn", "idle", "ht-p3-idle").await;

    let snap2 = fetch_snapshot(&engine, &mut rx, "ht-snap2", "s-host-turn").await;
    assert_eq!(
        snap2["header"]["updatedAt"].as_str(),
        Some(updated_at_before_next_host.as_str()),
        "standalone host turn with touchActivityTimestamp=false must preserve header.updatedAt"
    );

    engine.shutdown().await;
}
