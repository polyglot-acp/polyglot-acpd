//! Deterministic contract tests for ADR 0008 protocol-boundary lifecycle hooks
//! (`hookSubscriptions`, `host.hook.invoke`, `host.hook.result`, timeouts, and failure policies).

use std::sync::{Arc, Mutex as StdMutex};

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use super::*;

#[derive(Default)]
struct RecordedUpstream {
    prompts: StdMutex<Vec<String>>,
    permission_outcomes: StdMutex<Vec<Value>>,
}

struct HookMockFactory {
    recorded: Arc<RecordedUpstream>,
    request_permission: bool,
}

impl AgentTransportFactory for HookMockFactory {
    fn connect<'a>(
        &'a self,
        _manifest: &'a ProviderManifest,
        _working_dir: &'a str,
        _env_overrides: &'a BTreeMap<String, String>,
    ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
        let recorded = Arc::clone(&self.recorded);
        let request_permission = self.request_permission;
        Box::pin(async move {
            let (client_read, mut server_write) = tokio::io::duplex(16384);
            let (server_read, client_write) = tokio::io::duplex(16384);

            tokio::spawn(async move {
                let mut reader = BufReader::new(server_read);
                let mut line = String::new();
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
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": frame.id,
                                "result": {
                                    "protocolVersion": 1,
                                    "agentCapabilities": { "loadSession": true },
                                    "agentInfo": { "name": "HookMock", "version": "1.0.0" }
                                }
                            });
                            let _ = server_write.write_all(format!("{resp}\n").as_bytes()).await;
                        }
                        Some("session/new") => {
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": frame.id,
                                "result": { "sessionId": "acp-hook-1" }
                            });
                            let _ = server_write.write_all(format!("{resp}\n").as_bytes()).await;
                        }
                        Some("session/prompt") => {
                            let prompt_text = frame
                                .params
                                .as_ref()
                                .and_then(|p| p["prompt"].as_array())
                                .and_then(|arr| arr.first())
                                .and_then(|b| b["text"].as_str())
                                .unwrap_or("")
                                .to_string();
                            recorded.prompts.lock().unwrap().push(prompt_text);

                            if request_permission {
                                let perm = json!({
                                    "jsonrpc": "2.0",
                                    "id": 91,
                                    "method": "session/request_permission",
                                    "params": {
                                        "sessionId": "acp-hook-1",
                                        "toolCall": {
                                            "toolCallId": "tc_hook_1",
                                            "title": "Run shell command",
                                            "kind": "execute"
                                        },
                                        "options": [
                                            { "optionId": "allow_once", "name": "Allow once", "kind": "allow_once" },
                                            { "optionId": "reject_once", "name": "Reject", "kind": "reject_once" }
                                        ]
                                    }
                                });
                                let _ =
                                    server_write.write_all(format!("{perm}\n").as_bytes()).await;
                                let _ = server_write.flush().await;

                                let mut perm_reply = String::new();
                                if reader.read_line(&mut perm_reply).await.unwrap_or(0) > 0 {
                                    if let Ok(reply_frame) =
                                        serde_json::from_str::<JsonRpcFrame>(perm_reply.trim())
                                    {
                                        if let Some(res) = reply_frame.result {
                                            recorded
                                                .permission_outcomes
                                                .lock()
                                                .unwrap()
                                                .push(res["outcome"].clone());
                                        }
                                    }
                                }
                            }

                            let chunk = json!({
                                "jsonrpc": "2.0",
                                "method": "session/update",
                                "params": {
                                    "sessionId": "acp-hook-1",
                                    "update": {
                                        "sessionUpdate": "agent_message_chunk",
                                        "content": { "type": "text", "text": "done" }
                                    }
                                }
                            });
                            let _ = server_write
                                .write_all(format!("{chunk}\n").as_bytes())
                                .await;
                            let done = json!({
                                "jsonrpc": "2.0",
                                "id": frame.id,
                                "result": { "stopReason": "end_turn" }
                            });
                            let _ = server_write.write_all(format!("{done}\n").as_bytes()).await;
                        }
                        _ => {}
                    }
                    let _ = server_write.flush().await;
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

async fn make_hook_test_engine(
    recorded: Arc<RecordedUpstream>,
    request_permission: bool,
) -> AcpdEngine {
    let manifest = fake_manifest("mock");
    AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-hook-test".to_string(),
            manifests: vec![manifest],
            coalesce_window_ms: 5,
            ..Default::default()
        },
        Arc::new(HookMockFactory {
            recorded,
            request_permission,
        }),
    )
    .await
    .expect("engine")
}

async fn wait_for_idle_turn(rx: &mut broadcast::Receiver<Envelope>, session_id: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let env = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .expect("timed out waiting for turn idle")
            .expect("broadcast open");
        if env.message_type == "session.delta"
            && env.payload["sessionId"].as_str() == Some(session_id)
        {
            if let Some(ops) = env.payload["ops"].as_array() {
                let done = ops.iter().any(|op| {
                    op["op"].as_str() == Some("status_update")
                        && op["status"].as_str() == Some("idle")
                });
                if done {
                    return;
                }
            }
        }
    }
}

#[tokio::test]
async fn before_prompt_rewrites_prompt_when_subscribed() {
    let recorded = Arc::new(RecordedUpstream::default());
    let engine = make_hook_test_engine(Arc::clone(&recorded), false).await;
    let mut rx = engine.subscribe_events();

    engine
        .handle_envelope(Envelope::new(
            "c1",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "s-bp-rw",
                "agentId": "mock",
                "hookSubscriptions": [
                    { "event": "before_prompt", "timeoutMs": 1000, "failurePolicy": "fail_closed" }
                ]
            }),
        ))
        .await;

    engine
        .handle_envelope(Envelope::new(
            "p1",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-bp-rw",
                "prompt": "raw user text"
            }),
        ))
        .await;

    // Wait for `host.hook.invoke` and respond with a rewritten prompt.
    let invoke = loop {
        let env = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("invoke timeout")
            .expect("broadcast");
        if env.message_type == "host.hook.invoke" {
            break env;
        }
    };
    let parsed: HostHookInvokeEvent =
        serde_json::from_value(invoke.payload).expect("parse invoke");
    assert_eq!(parsed.event, ProtocolHookEvent::BeforePrompt);
    assert_eq!(parsed.prompt.as_deref(), Some("raw user text"));

    engine
        .handle_envelope(Envelope::new(
            "hr1",
            "host.hook.result",
            now_rfc3339(),
            json!({
                "invocationId": parsed.invocation_id,
                "sessionId": "s-bp-rw",
                "action": "continue",
                "prompt": "[enriched] raw user text"
            }),
        ))
        .await;

    wait_for_idle_turn(&mut rx, "s-bp-rw").await;
    let prompts = recorded.prompts.lock().unwrap().clone();
    assert_eq!(prompts, vec!["[enriched] raw user text".to_string()]);
}

#[tokio::test]
async fn before_prompt_reject_blocks_upstream_dispatch() {
    let recorded = Arc::new(RecordedUpstream::default());
    let engine = make_hook_test_engine(Arc::clone(&recorded), false).await;
    let mut rx = engine.subscribe_events();

    engine
        .handle_envelope(Envelope::new(
            "c2",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "s-bp-rej",
                "agentId": "mock",
                "hookSubscriptions": [
                    { "event": "before_prompt", "timeoutMs": 1000, "failurePolicy": "fail_open" }
                ]
            }),
        ))
        .await;

    engine
        .handle_envelope(Envelope::new(
            "p2",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-bp-rej",
                "prompt": "secret key dump"
            }),
        ))
        .await;

    let invoke = loop {
        let env = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("invoke timeout")
            .expect("broadcast");
        if env.message_type == "host.hook.invoke" {
            break env;
        }
    };
    let invocation_id = invoke.payload["invocationId"].as_str().unwrap().to_string();

    engine
        .handle_envelope(Envelope::new(
            "hr2",
            "host.hook.result",
            now_rfc3339(),
            json!({
                "invocationId": invocation_id,
                "sessionId": "s-bp-rej",
                "action": "reject",
                "reason": "Blocked secret exfiltration"
            }),
        ))
        .await;

    wait_for_idle_turn(&mut rx, "s-bp-rej").await;
    assert!(
        recorded.prompts.lock().unwrap().is_empty(),
        "rejected prompt must never reach upstream session/prompt"
    );
}

#[tokio::test]
async fn before_prompt_timeout_honors_fail_open_and_fail_closed() {
    // 1. fail_open timeout proceeds to upstream.
    let recorded_open = Arc::new(RecordedUpstream::default());
    let engine_open = make_hook_test_engine(Arc::clone(&recorded_open), false).await;
    let mut rx_open = engine_open.subscribe_events();

    engine_open
        .handle_envelope(Envelope::new(
            "co1",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "s-to-open",
                "agentId": "mock",
                "hookSubscriptions": [
                    { "event": "before_prompt", "timeoutMs": 60, "failurePolicy": "fail_open" }
                ]
            }),
        ))
        .await;
    engine_open
        .handle_envelope(Envelope::new(
            "po1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-to-open", "prompt": "open pass" }),
        ))
        .await;
    wait_for_idle_turn(&mut rx_open, "s-to-open").await;
    assert_eq!(
        recorded_open.prompts.lock().unwrap().as_slice(),
        &["open pass".to_string()]
    );

    // 2. fail_closed timeout blocks upstream dispatch.
    let recorded_closed = Arc::new(RecordedUpstream::default());
    let engine_closed = make_hook_test_engine(Arc::clone(&recorded_closed), false).await;
    let mut rx_closed = engine_closed.subscribe_events();

    engine_closed
        .handle_envelope(Envelope::new(
            "cc1",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "s-to-closed",
                "agentId": "mock",
                "hookSubscriptions": [
                    { "event": "before_prompt", "timeoutMs": 60, "failurePolicy": "fail_closed" }
                ]
            }),
        ))
        .await;
    engine_closed
        .handle_envelope(Envelope::new(
            "pc1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-to-closed", "prompt": "closed block" }),
        ))
        .await;
    wait_for_idle_turn(&mut rx_closed, "s-to-closed").await;
    assert!(recorded_closed.prompts.lock().unwrap().is_empty());
}

#[tokio::test]
async fn permission_hook_can_allow_deny_and_fail_closed() {
    // 1. Allow via hook bypasses interactive approval.requested.
    let rec_allow = Arc::new(RecordedUpstream::default());
    let eng_allow = make_hook_test_engine(Arc::clone(&rec_allow), true).await;
    let mut rx_allow = eng_allow.subscribe_events();

    eng_allow
        .handle_envelope(Envelope::new(
            "ca1",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "s-perm-allow",
                "agentId": "mock",
                "hookSubscriptions": [
                    { "event": "on_permission_request", "timeoutMs": 1000, "failurePolicy": "fail_open" }
                ]
            }),
        ))
        .await;
    eng_allow
        .handle_envelope(Envelope::new(
            "pa1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-perm-allow", "prompt": "run tool" }),
        ))
        .await;

    let mut saw_approval_requested = false;
    let invoke = loop {
        let env = tokio::time::timeout(Duration::from_secs(2), rx_allow.recv())
            .await
            .expect("perm invoke timeout")
            .expect("broadcast");
        if env.message_type == "approval.requested" {
            saw_approval_requested = true;
        }
        if env.message_type == "host.hook.invoke" {
            break env;
        }
    };
    let parsed: HostHookInvokeEvent =
        serde_json::from_value(invoke.payload).expect("parse perm invoke");
    assert_eq!(parsed.event, ProtocolHookEvent::OnPermissionRequest);
    assert_eq!(
        parsed.permission.as_ref().and_then(|p| p.title.as_deref()),
        Some("Run shell command")
    );

    eng_allow
        .handle_envelope(Envelope::new(
            "hra1",
            "host.hook.result",
            now_rfc3339(),
            json!({
                "invocationId": parsed.invocation_id,
                "sessionId": "s-perm-allow",
                "action": "allow",
                "permissionOptionId": "allow_once"
            }),
        ))
        .await;

    wait_for_idle_turn(&mut rx_allow, "s-perm-allow").await;
    assert!(!saw_approval_requested);
    let outcomes = rec_allow.permission_outcomes.lock().unwrap().clone();
    assert_eq!(outcomes.len(), 1);
    assert_eq!(outcomes[0]["outcome"], "selected");
    assert_eq!(outcomes[0]["optionId"], "allow_once");

    // 2. fail_closed timeout denies/cancels upstream permission immediately.
    let rec_deny = Arc::new(RecordedUpstream::default());
    let eng_deny = make_hook_test_engine(Arc::clone(&rec_deny), true).await;
    let mut rx_deny = eng_deny.subscribe_events();

    eng_deny
        .handle_envelope(Envelope::new(
            "cd1",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "s-perm-deny",
                "agentId": "mock",
                "hookSubscriptions": [
                    { "event": "on_permission_request", "timeoutMs": 60, "failurePolicy": "fail_closed" }
                ]
            }),
        ))
        .await;
    eng_deny
        .handle_envelope(Envelope::new(
            "pd1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-perm-deny", "prompt": "run tool" }),
        ))
        .await;
    wait_for_idle_turn(&mut rx_deny, "s-perm-deny").await;
    let deny_outcomes = rec_deny.permission_outcomes.lock().unwrap().clone();
    assert_eq!(deny_outcomes.len(), 1);
    assert_eq!(deny_outcomes[0]["outcome"], "cancelled");
}

#[tokio::test]
async fn unsubscribed_session_emits_zero_hook_invocations() {
    let recorded = Arc::new(RecordedUpstream::default());
    let engine = make_hook_test_engine(Arc::clone(&recorded), false).await;
    let mut rx = engine.subscribe_events();

    engine
        .handle_envelope(Envelope::new(
            "cu1",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "s-no-hooks",
                "agentId": "mock"
            }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "pu1",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-no-hooks",
                "prompt": "direct prompt"
            }),
        ))
        .await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let env = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .expect("idle timeout")
            .expect("broadcast");
        assert_ne!(
            env.message_type, "host.hook.invoke",
            "unsubscribed session must never emit host.hook.invoke"
        );
        if env.message_type == "session.delta"
            && env.payload["sessionId"].as_str() == Some("s-no-hooks")
        {
            if env.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|op| {
                    op["op"].as_str() == Some("status_update")
                        && op["status"].as_str() == Some("idle")
                })
            }) {
                break;
            }
        }
    }
    assert_eq!(
        recorded.prompts.lock().unwrap().as_slice(),
        &["direct prompt".to_string()]
    );
}

async fn next_envelope_of_type(
    rx: &mut broadcast::Receiver<Envelope>,
    msg_type: &str,
) -> Envelope {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let env = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .expect("timed out waiting for envelope")
            .expect("broadcast open");
        if env.message_type == msg_type {
            return env;
        }
    }
}

#[tokio::test]
async fn before_prompt_rewrites_non_empty_blocks_queues_concurrent_prompt_and_ignores_wrong_session_reply() {
    let recorded = Arc::new(RecordedUpstream::default());
    let engine = make_hook_test_engine(Arc::clone(&recorded), false).await;
    let mut rx = engine.subscribe_events();

    engine
        .handle_envelope(Envelope::new(
            "c_blk",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "s-blk",
                "agentId": "mock",
                "hookSubscriptions": [
                    { "event": "before_prompt", "timeoutMs": 2000, "failurePolicy": "fail_closed" }
                ]
            }),
        ))
        .await;

    // 1. Send prompt WITH non-empty `blocks` (matching Flutter client payloads).
    engine
        .handle_envelope(Envelope::new(
            "p_blk_1",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-blk",
                "prompt": "raw text",
                "blocks": [{ "type": "text", "text": "raw text" }]
            }),
        ))
        .await;

    let invoke = next_envelope_of_type(&mut rx, "host.hook.invoke").await;
    let inv_id = invoke.payload["invocationId"].as_str().unwrap().to_string();

    // 2. While `before_prompt` awaits Host reply, a concurrent prompt MUST be FIFO-queued (not run in parallel).
    engine
        .handle_envelope(Envelope::new(
            "p_blk_2",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-blk",
                "prompt": "second prompt",
                "blocks": [{ "type": "text", "text": "second prompt" }]
            }),
        ))
        .await;
    let ack2 = next_envelope_of_type(&mut rx, "ack").await;
    // Drain earlier acks until we see correlationId == p_blk_2
    let mut second_ack = ack2;
    while second_ack.correlation_id.as_deref() != Some("p_blk_2") {
        second_ack = next_envelope_of_type(&mut rx, "ack").await;
    }
    assert_eq!(second_ack.payload["detail"].as_str(), Some("queued"));

    // 3. A mismatched sessionId reply MUST return an error WITHOUT dropping the live waiter.
    engine
        .handle_envelope(Envelope::new(
            "hr_bad",
            "host.hook.result",
            now_rfc3339(),
            json!({
                "invocationId": inv_id,
                "sessionId": "wrong-session",
                "action": "continue"
            }),
        ))
        .await;
    let mismatch_err = next_envelope_of_type(&mut rx, "error").await;
    assert_eq!(
        mismatch_err.payload["code"].as_str(),
        Some("hook_session_mismatch")
    );

    // 4. Now send the valid prompt-only rewrite (blocks omitted) — upstream MUST receive rewritten text!
    engine
        .handle_envelope(Envelope::new(
            "hr_ok_1",
            "host.hook.result",
            now_rfc3339(),
            json!({
                "invocationId": inv_id,
                "sessionId": "s-blk",
                "action": "continue",
                "prompt": "[hook-rewritten] raw text"
            }),
        ))
        .await;

    // 5. After turn 1 settles, queued turn 2 triggers its own `before_prompt`.
    //    While drained turn 2 awaits its hook reply, a 3rd concurrent prompt MUST ALSO
    //    be FIFO-queued (never racing into a parallel turn because drain reserved turn status).
    let invoke2 = next_envelope_of_type(&mut rx, "host.hook.invoke").await;
    let inv_id2 = invoke2.payload["invocationId"]
        .as_str()
        .unwrap()
        .to_string();

    engine
        .handle_envelope(Envelope::new(
            "p_blk_3",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-blk",
                "prompt": "third prompt while drained turn 2 awaits hook"
            }),
        ))
        .await;
    let mut third_ack = next_envelope_of_type(&mut rx, "ack").await;
    while third_ack.correlation_id.as_deref() != Some("p_blk_3") {
        third_ack = next_envelope_of_type(&mut rx, "ack").await;
    }
    assert_eq!(
        third_ack.payload["detail"].as_str(),
        Some("queued"),
        "prompt arriving while drained turn awaits before_prompt must be queued"
    );

    engine
        .handle_envelope(Envelope::new(
            "hr_ok_2",
            "host.hook.result",
            now_rfc3339(),
            json!({
                "invocationId": inv_id2,
                "sessionId": "s-blk",
                "action": "continue"
            }),
        ))
        .await;

    // 6. After turn 2 settles, queued turn 3 triggers its own `before_prompt`; allow it cleanly.
    let invoke3 = next_envelope_of_type(&mut rx, "host.hook.invoke").await;
    let inv_id3 = invoke3.payload["invocationId"]
        .as_str()
        .unwrap()
        .to_string();
    engine
        .handle_envelope(Envelope::new(
            "hr_ok_3",
            "host.hook.result",
            now_rfc3339(),
            json!({
                "invocationId": inv_id3,
                "sessionId": "s-blk",
                "action": "continue"
            }),
        ))
        .await;

    // Wait for all three prompts to reach upstream in strict FIFO order.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if recorded.prompts.lock().unwrap().len() >= 3 {
            break;
        }
        let _ = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .expect("third prompt completion timeout");
    }
    assert_eq!(
        recorded.prompts.lock().unwrap().as_slice(),
        &[
            "[hook-rewritten] raw text".to_string(),
            "second prompt".to_string(),
            "third prompt while drained turn 2 awaits hook".to_string(),
        ]
    );
}
