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

async fn next_envelope_of_type(rx: &mut broadcast::Receiver<Envelope>, msg_type: &str) -> Envelope {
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

/// Canonical `before_prompt` lifecycle backbone (ADR 0008):
/// exercises unsubscribed zero-invocation passthrough, subscribed non-empty `blocks` rewrite,
/// concurrent FIFO queueing during hook wait (both initial & drained turns), mismatched-session
/// reply rejection without dropping the waiter, `reject` blocking upstream, and `fail_open` vs
/// `fail_closed` timeouts on a single shared engine.
#[tokio::test]
async fn before_prompt_hook_lifecycle_backbone() {
    let recorded = Arc::new(RecordedUpstream::default());
    let engine = make_hook_test_engine(Arc::clone(&recorded), false).await;
    let mut rx = engine.subscribe_events();

    // 1. Unsubscribed session emits zero `host.hook.invoke` and dispatches directly.
    engine
        .handle_envelope(Envelope::new(
            "cu1",
            "session.create",
            now_rfc3339(),
            json!({ "sessionId": "s-no-hooks", "agentId": "mock" }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "pu1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-no-hooks", "prompt": "direct prompt" }),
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
            && env.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|op| {
                    op["op"].as_str() == Some("status_update")
                        && op["status"].as_str() == Some("idle")
                })
            })
        {
            break;
        }
    }
    assert_eq!(
        std::mem::take(&mut *recorded.prompts.lock().unwrap()),
        vec!["direct prompt".to_string()]
    );

    // 2. Subscribed `before_prompt`: non-empty `blocks` rewrite + FIFO queueing + mismatch guard.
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

    let invoke1 = next_envelope_of_type(&mut rx, "host.hook.invoke").await;
    let parsed1: HostHookInvokeEvent =
        serde_json::from_value(invoke1.payload).expect("parse invoke1");
    assert_eq!(parsed1.event, ProtocolHookEvent::BeforePrompt);
    assert_eq!(parsed1.prompt.as_deref(), Some("raw text"));

    // Concurrent prompt while hook awaits reply MUST queue FIFO.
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
    let mut ack2 = next_envelope_of_type(&mut rx, "ack").await;
    while ack2.correlation_id.as_deref() != Some("p_blk_2") {
        ack2 = next_envelope_of_type(&mut rx, "ack").await;
    }
    assert_eq!(ack2.payload["detail"].as_str(), Some("queued"));

    // Wrong sessionId reply returns error WITHOUT dropping the live waiter.
    engine
        .handle_envelope(Envelope::new(
            "hr_bad",
            "host.hook.result",
            now_rfc3339(),
            json!({
                "invocationId": parsed1.invocation_id,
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

    // Prompt-only rewrite propagates through non-empty `blocks`.
    engine
        .handle_envelope(Envelope::new(
            "hr_ok_1",
            "host.hook.result",
            now_rfc3339(),
            json!({
                "invocationId": parsed1.invocation_id,
                "sessionId": "s-blk",
                "action": "continue",
                "prompt": "[hook-rewritten] raw text"
            }),
        ))
        .await;

    // Drained turn 2 triggers its own hook; prompt 3 arriving during that wait also queues FIFO.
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
            json!({ "sessionId": "s-blk", "prompt": "third prompt" }),
        ))
        .await;
    let mut ack3 = next_envelope_of_type(&mut rx, "ack").await;
    while ack3.correlation_id.as_deref() != Some("p_blk_3") {
        ack3 = next_envelope_of_type(&mut rx, "ack").await;
    }
    assert_eq!(ack3.payload["detail"].as_str(), Some("queued"));

    engine
        .handle_envelope(Envelope::new(
            "hr_ok_2",
            "host.hook.result",
            now_rfc3339(),
            json!({ "invocationId": inv_id2, "sessionId": "s-blk", "action": "continue" }),
        ))
        .await;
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
            json!({ "invocationId": inv_id3, "sessionId": "s-blk", "action": "continue" }),
        ))
        .await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while recorded.prompts.lock().unwrap().len() < 3 {
        let _ = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .expect("third prompt completion timeout");
    }
    assert_eq!(
        std::mem::take(&mut *recorded.prompts.lock().unwrap()),
        vec![
            "[hook-rewritten] raw text".to_string(),
            "second prompt".to_string(),
            "third prompt".to_string(),
        ]
    );

    // 3. `reject` action blocks upstream dispatch completely.
    engine
        .handle_envelope(Envelope::new(
            "c_rej",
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
            "p_rej",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-bp-rej", "prompt": "secret key dump" }),
        ))
        .await;
    let inv_rej = next_envelope_of_type(&mut rx, "host.hook.invoke").await;
    engine
        .handle_envelope(Envelope::new(
            "hr_rej",
            "host.hook.result",
            now_rfc3339(),
            json!({
                "invocationId": inv_rej.payload["invocationId"],
                "sessionId": "s-bp-rej",
                "action": "reject",
                "reason": "Blocked secret exfiltration"
            }),
        ))
        .await;
    wait_for_idle_turn(&mut rx, "s-bp-rej").await;
    assert!(recorded.prompts.lock().unwrap().is_empty());

    // 4. Timeouts honor `fail_open` (proceeds) vs `fail_closed` (blocks).
    for (sid, policy, expected) in [
        ("s-to-open", "fail_open", vec!["open pass".to_string()]),
        ("s-to-closed", "fail_closed", Vec::<String>::new()),
    ] {
        engine
            .handle_envelope(Envelope::new(
                format!("c_{sid}"),
                "session.create",
                now_rfc3339(),
                json!({
                    "sessionId": sid,
                    "agentId": "mock",
                    "hookSubscriptions": [
                        { "event": "before_prompt", "timeoutMs": 60, "failurePolicy": policy }
                    ]
                }),
            ))
            .await;
        engine
            .handle_envelope(Envelope::new(
                format!("p_{sid}"),
                "prompt.send",
                now_rfc3339(),
                json!({
                    "sessionId": sid,
                    "prompt": if policy == "fail_open" { "open pass" } else { "closed block" }
                }),
            ))
            .await;
        wait_for_idle_turn(&mut rx, sid).await;
        assert_eq!(
            std::mem::take(&mut *recorded.prompts.lock().unwrap()),
            expected
        );
    }
}

/// Canonical `on_permission_request` hook backbone (ADR 0008):
/// verifies `allow` bypasses interactive `approval.requested` and `fail_closed` timeout denies.
#[tokio::test]
async fn permission_hook_lifecycle_backbone() {
    let recorded = Arc::new(RecordedUpstream::default());
    let engine = make_hook_test_engine(Arc::clone(&recorded), true).await;
    let mut rx = engine.subscribe_events();

    // 1. Allow via hook bypasses interactive approval.requested.
    engine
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
    engine
        .handle_envelope(Envelope::new(
            "pa1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-perm-allow", "prompt": "run tool" }),
        ))
        .await;

    let mut saw_approval_requested = false;
    let invoke = loop {
        let env = tokio::time::timeout(Duration::from_secs(2), rx.recv())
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
    engine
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
    wait_for_idle_turn(&mut rx, "s-perm-allow").await;
    assert!(!saw_approval_requested);
    let allow_outcomes = std::mem::take(&mut *recorded.permission_outcomes.lock().unwrap());
    assert_eq!(allow_outcomes.len(), 1);
    assert_eq!(allow_outcomes[0]["outcome"], "selected");
    assert_eq!(allow_outcomes[0]["optionId"], "allow_once");

    // 2. fail_closed timeout denies/cancels upstream permission immediately.
    engine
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
    engine
        .handle_envelope(Envelope::new(
            "pd1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-perm-deny", "prompt": "run tool" }),
        ))
        .await;
    wait_for_idle_turn(&mut rx, "s-perm-deny").await;
    let deny_outcomes = std::mem::take(&mut *recorded.permission_outcomes.lock().unwrap());
    assert_eq!(deny_outcomes.len(), 1);
    assert_eq!(deny_outcomes[0]["outcome"], "cancelled");
}
