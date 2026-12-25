mod branch;
mod hook;
mod liveness_invariants;
mod steering;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use super::prompt::build_blocks_from_attachments;
use super::*;
use crate::acp::JsonRpcFrame;
use crate::hub::*;
use crate::provider::load_provider_manifest_str;

struct MockAcpFactory;

impl AgentTransportFactory for MockAcpFactory {
    fn connect<'a>(
        &'a self,
        _manifest: &'a ProviderManifest,
        _working_dir: &'a str,
        _env_overrides: &'a BTreeMap<String, String>,
    ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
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
                                    "agentCapabilities": {
                                        "loadSession": true,
                                        "sessionCapabilities": { "resume": {} }
                                    },
                                    "agentInfo": { "name": "MockAgent", "version": "1.0.0" }
                                }
                            });
                            server_write
                                .write_all(format!("{resp}\n").as_bytes())
                                .await
                                .unwrap();
                        }
                        Some("session/new") => {
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": frame.id,
                                "result": { "sessionId": "acp-mock-1" }
                            });
                            server_write
                                .write_all(format!("{resp}\n").as_bytes())
                                .await
                                .unwrap();
                        }
                        Some("session/resume") => {
                            let sid = frame
                                .params
                                .as_ref()
                                .and_then(|p| p["sessionId"].as_str())
                                .unwrap_or("acp-resumed");
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": frame.id,
                                "result": { "sessionId": sid }
                            });
                            server_write
                                .write_all(format!("{resp}\n").as_bytes())
                                .await
                                .unwrap();
                        }
                        Some("session/prompt") => {
                            let perm = json!({
                                "jsonrpc": "2.0",
                                "id": 77,
                                "method": "session/request_permission",
                                "params": {
                                    "sessionId": "acp-mock-1",
                                    "toolCall": { "toolCallId": "tc1", "title": "Run tests", "kind": "execute" },
                                    "options": [
                                        { "optionId": "allow_once", "name": "Allow once", "kind": "allow_once" }
                                    ]
                                }
                            });
                            server_write
                                .write_all(format!("{perm}\n").as_bytes())
                                .await
                                .unwrap();
                            server_write.flush().await.unwrap();

                            let mut perm_reply = String::new();
                            reader.read_line(&mut perm_reply).await.unwrap();
                            let reply_frame: JsonRpcFrame =
                                serde_json::from_str(perm_reply.trim()).unwrap();
                            assert_eq!(
                                reply_frame.result.unwrap()["outcome"]["optionId"],
                                "allow_once"
                            );

                            let chunk1 = json!({
                                "jsonrpc": "2.0",
                                "method": "session/update",
                                "params": {
                                    "sessionId": "acp-mock-1",
                                    "update": {
                                        "sessionUpdate": "agent_message_chunk",
                                        "content": { "type": "text", "text": "All tests " }
                                    }
                                }
                            });
                            let chunk2 = json!({
                                "jsonrpc": "2.0",
                                "method": "session/update",
                                "params": {
                                    "sessionId": "acp-mock-1",
                                    "update": {
                                        "sessionUpdate": "agent_message_chunk",
                                        "content": { "type": "text", "text": "passed!" }
                                    }
                                }
                            });
                            let done = json!({
                                "jsonrpc": "2.0",
                                "id": frame.id,
                                "result": { "stopReason": "end_turn" }
                            });
                            server_write
                                .write_all(format!("{chunk1}\n{chunk2}\n{done}\n").as_bytes())
                                .await
                                .unwrap();
                        }
                        _ => {}
                    }
                    server_write.flush().await.unwrap();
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

fn fake_manifest(id: &str) -> ProviderManifest {
    let kind = match id {
        "codex" => "codex",
        "grok" => "grok",
        _ => "antigravity",
    };
    load_provider_manifest_str(
        &format!(
            r#"
schema_version: 1
id: {id}
name: {id}
provider_kind: {kind}
launch:
  command: {id}
  args: ["acp"]
"#
        ),
        "test.yaml",
    )
    .expect("valid test manifest")
}

async fn next_matching<F>(rx: &mut broadcast::Receiver<Envelope>, mut pred: F) -> Envelope
where
    F: FnMut(&Envelope) -> bool,
{
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let env = rx.recv().await.expect("engine broadcast open");
            if pred(&env) {
                return env;
            }
        }
    })
    .await
    .expect("timed out awaiting matching envelope")
}

#[tokio::test]
async fn full_stateless_engine_session_prompt_approval_hydrate_and_switch() {
    let yaml = include_str!("../../../../../spec/providers/antigravity.yaml");
    let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "test-node".to_string(),
            node_name: "Test Node".to_string(),
            node_kind: NodeKind::AcpdDaemon,
            providers_dir: None,
            manifests: vec![manifest],
            coalesce_window_ms: 8,
            ..EngineConfig::default()
        },
        Arc::new(MockAcpFactory),
    )
    .await
    .expect("engine");

    let mut rx = engine.subscribe_events();

    // 1. Create session via Hub Protocol v1 envelope with mcpServers passthrough.
    let create_env = Envelope::new(
        "req-create",
        "session.create",
        now_rfc3339(),
        json!({
            "workspacePath": "/repo",
            "agentId": "agy",
            "title": "Engine E2E",
            "mcpServers": [{ "name": "polyglot_plan", "url": "http://127.0.0.1:1234/mcp" }]
        }),
    );
    engine.handle_envelope(create_env).await;

    let session_id = loop {
        let ev = rx.recv().await.unwrap();
        if ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("req-create") {
            break ev.payload["session"]["id"].as_str().unwrap().to_string();
        }
    };

    // 2. Send prompt -> engine spawns mock ACP -> emits approval.requested.
    let prompt_env = Envelope::new(
        "req-prompt",
        "prompt.send",
        now_rfc3339(),
        json!({
            "sessionId": session_id,
            "prompt": "Run cargo test",
            "clientMessageId": "cmid-1",
            "senderDeviceName": "MacBook Pro"
        }),
    );
    engine.handle_envelope(prompt_env).await;

    let approval_id = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ev = rx.recv().await.unwrap();
            if ev.message_type == "approval.requested" {
                break ev.payload["approvalId"].as_str().unwrap().to_string();
            }
        }
    })
    .await
    .expect("approval requested");

    // 3. Approve permission -> agent finishes turn -> deltas stream + affinity recorded.
    let decide_env = Envelope::new(
        "req-approve",
        "approval.decide",
        now_rfc3339(),
        json!({
            "approvalId": approval_id,
            "sessionId": session_id,
            "decidedByDeviceId": "dev-phone",
            "outcome": { "kind": "permission_selected", "optionId": "allow_once" }
        }),
    );
    engine.handle_envelope(decide_env).await;

    let mut saw_done = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Ok(ev) = rx.recv().await {
            if ev.message_type == "session.delta" {
                if let Some(ops) = ev.payload["ops"].as_array() {
                    for op in ops {
                        if op["op"] == "status_update" && op["activityState"] == "done" {
                            saw_done = true;
                        }
                    }
                }
                if saw_done {
                    break;
                }
            }
        }
    })
    .await
    .expect("turn finished");
    assert!(saw_done);

    // 4. Subscribe -> snapshot contains normalized transcript AND providerAffinities.
    let sub_env = Envelope::new(
        "req-sub",
        "session.subscribe",
        now_rfc3339(),
        json!({ "sessionId": session_id }),
    );
    engine.handle_envelope(sub_env).await;
    let snap = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ev = rx.recv().await.unwrap();
            if ev.message_type == "session.snapshot" {
                break ev;
            }
        }
    })
    .await
    .expect("snapshot");
    let entries = snap.payload["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0]["type"], "user_prompt");
    assert_eq!(entries[0]["senderDeviceName"], "MacBook Pro");
    assert_eq!(entries[1]["type"], "assistant_message");
    assert_eq!(entries[1]["text"], "All tests passed!");
    assert_eq!(
        snap.payload["providerAffinities"]["agy"]["acpSessionId"],
        "acp-mock-1"
    );

    // 5. Stateless cold hydrate with bypassPermissions auto-approves cleanly via Tier 1 resume!
    let hydrate_env = Envelope::new(
        "req-hydrate",
        "session.hydrate",
        now_rfc3339(),
        json!({
            "sessionId": "cold-sess-1",
            "agentId": "agy",
            "workspacePath": "/repo",
            "title": "Cold Hydrated",
            "initialSeq": 10,
            "bypassPermissions": true,
            "providerAffinities": {
                "agy": { "acpSessionId": "acp-saved-99", "syncedEntryCount": 2 }
            }
        }),
    );
    engine.handle_envelope(hydrate_env).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let ev = rx.recv().await.unwrap();
            if ev.correlation_id.as_deref() == Some("req-hydrate") {
                assert_eq!(ev.payload["detail"], "session_hydrated");
                break;
            }
        }
    })
    .await
    .expect("hydrated ack");

    engine
        .handle_envelope(Envelope::new(
            "req-cold-prompt",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "cold-sess-1", "prompt": "Resume me" }),
        ))
        .await;

    let mut cold_done = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Ok(ev) = rx.recv().await {
            if ev.message_type == "session.delta" && ev.payload["sessionId"] == "cold-sess-1" {
                assert!(ev.payload["seq"].as_u64().unwrap() > 10);
                if let Some(ops) = ev.payload["ops"].as_array() {
                    if ops
                        .iter()
                        .any(|op| op["op"] == "status_update" && op["activityState"] == "done")
                    {
                        cold_done = true;
                        break;
                    }
                }
            }
        }
    })
    .await
    .expect("cold turn finished via bypassPermissions");
    assert!(cold_done);
}

#[tokio::test]
async fn engine_recognizes_desktop_host_rpcs_with_structured_error() {
    let engine = AcpdEngine::new(EngineConfig::default())
        .await
        .expect("engine");
    let mut rx = engine.subscribe_events();

    for msg_type in [
        "session.shell",
        "shell.highlight",
        "shell.complete",
        "node.skills.list",
        "node.file.read",
        "node.file.write",
        "node.mcp.call",
    ] {
        let req_id = format!("req-{msg_type}");
        let env = Envelope::new(req_id.clone(), msg_type, now_rfc3339(), json!({}));
        engine.handle_envelope(env).await;

        let reply = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let ev = rx.recv().await.unwrap();
                if ev.correlation_id.as_deref() == Some(req_id.as_str()) {
                    break ev;
                }
            }
        })
        .await
        .expect("error reply");
        assert_eq!(reply.message_type, "error");
        assert_eq!(reply.payload["code"], "unsupported_in_headless_acpd");
    }
}

#[tokio::test]
async fn cross_provider_relay_propagates_full_and_delta_handoff_across_round_trips() {
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    struct RecordingRelayFactory {
        prompts: Arc<Mutex<Vec<(String, String)>>>,
        resumed_ids: Arc<Mutex<Vec<(String, String)>>>,
        seq: Arc<AtomicUsize>,
    }

    impl AgentTransportFactory for RecordingRelayFactory {
        fn connect<'a>(
            &'a self,
            manifest: &'a ProviderManifest,
            _cwd: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let provider_id = manifest.id.clone();
            let prompts = Arc::clone(&self.prompts);
            let resumed_ids = Arc::clone(&self.resumed_ids);
            let seq = Arc::clone(&self.seq);
            Box::pin(async move {
                let (client_read, mut server_write) = tokio::io::duplex(65536);
                let (server_read, client_write) = tokio::io::duplex(65536);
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
                                        "agentInfo": { "name": provider_id, "version": "1.0" },
                                        "agentCapabilities": {
                                            "sessionCapabilities": { "resume": {} }
                                        }
                                    }
                                });
                                server_write
                                    .write_all(format!("{resp}\n").as_bytes())
                                    .await
                                    .unwrap();
                            }
                            Some("session/new") => {
                                let n = seq.fetch_add(1, AtomicOrdering::SeqCst) + 1;
                                let sid = format!("acp-{provider_id}-{n}");
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "sessionId": sid }
                                });
                                server_write
                                    .write_all(format!("{resp}\n").as_bytes())
                                    .await
                                    .unwrap();
                            }
                            Some("session/resume") => {
                                let sid = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p.get("sessionId"))
                                    .and_then(Value::as_str)
                                    .unwrap_or("resumed")
                                    .to_string();
                                resumed_ids
                                    .lock()
                                    .await
                                    .push((provider_id.clone(), sid.clone()));
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "sessionId": sid }
                                });
                                server_write
                                    .write_all(format!("{resp}\n").as_bytes())
                                    .await
                                    .unwrap();
                            }
                            Some("session/prompt") => {
                                let text = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p.get("prompt"))
                                    .and_then(Value::as_array)
                                    .map(|arr| {
                                        arr.iter()
                                            .filter_map(|b| b.get("text").and_then(Value::as_str))
                                            .collect::<Vec<_>>()
                                            .join("\n")
                                    })
                                    .unwrap_or_default();
                                prompts.lock().await.push((provider_id.clone(), text));
                                let sid = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p.get("sessionId"))
                                    .and_then(Value::as_str)
                                    .unwrap_or("s")
                                    .to_string();
                                // Emit 10 verbose tool calls + 1 assistant message to verify
                                // tool calls never evict dialogue turns from handoff summaries.
                                for i in 0..10 {
                                    let tc = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": sid,
                                            "update": {
                                                "sessionUpdate": "tool_call",
                                                "toolCallId": format!("tc-{provider_id}-{i}"),
                                                "title": format!("Step {i}"),
                                                "status": "completed"
                                            }
                                        }
                                    });
                                    server_write
                                        .write_all(format!("{tc}\n").as_bytes())
                                        .await
                                        .unwrap();
                                }
                                let info = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": sid,
                                        "update": {
                                            "sessionUpdate": "session_info_update",
                                            "title": format!("Auto Title from {provider_id}")
                                        }
                                    }
                                });
                                let msg = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": sid,
                                        "update": {
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": {
                                                "type": "text",
                                                "text": format!("Reply from {provider_id}")
                                            }
                                        }
                                    }
                                });
                                let done = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "stopReason": "end_turn" }
                                });
                                server_write
                                    .write_all(format!("{info}\n{msg}\n{done}\n").as_bytes())
                                    .await
                                    .unwrap();
                            }
                            _ => {}
                        }
                        server_write.flush().await.unwrap();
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

    let make_manifest = |id: &str, name: &str| {
        load_provider_manifest_str(
            &format!(
                r#"
schema_version: 1
id: {id}
name: {name}
provider_kind: {id}
launch:
  command: {id}
  args: ["acp"]
"#
            ),
            id,
        )
        .unwrap()
    };

    let prompts = Arc::new(Mutex::new(Vec::new()));
    let resumed_ids = Arc::new(Mutex::new(Vec::new()));
    let factory = Arc::new(RecordingRelayFactory {
        prompts: Arc::clone(&prompts),
        resumed_ids: Arc::clone(&resumed_ids),
        seq: Arc::new(AtomicUsize::new(0)),
    });

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "relay-node".into(),
            node_name: "Relay Test".into(),
            node_kind: NodeKind::Desktop,
            providers_dir: None,
            manifests: vec![
                load_provider_manifest_str(
                    r#"
schema_version: 1
id: agy
name: Antigravity
provider_kind: antigravity
launch:
  command: agy
  args: ["acp"]
"#,
                    "agy",
                )
                .unwrap(),
                make_manifest("codex", "Codex"),
                make_manifest("grok", "Grok"),
            ],
            coalesce_window_ms: 8,
            ..EngineConfig::default()
        },
        factory,
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    async fn wait_turn_done(rx: &mut broadcast::Receiver<Envelope>, sid: &str) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Ok(ev) = rx.recv().await {
                if ev.message_type == "session.delta"
                    && ev.payload["sessionId"] == sid
                    && ev.payload["ops"].as_array().is_some_and(|ops| {
                        ops.iter()
                            .any(|o| o["op"] == "status_update" && o["activityState"] == "done")
                    })
                {
                    break;
                }
            }
        })
        .await
        .expect("turn done");
    }

    engine
        .handle_envelope(Envelope::new(
            "c1",
            "session.create",
            now_rfc3339(),
            json!({ "sessionId": "relay-1", "agentId": "agy", "workspacePath": "/repo" }),
        ))
        .await;

    // Turn 1: agy
    engine
        .handle_envelope(Envelope::new(
            "p1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "relay-1", "prompt": "Codeword ALPHA-1" }),
        ))
        .await;
    wait_turn_done(&mut rx, "relay-1").await;

    // Switch agy -> codex (first visit: full handoff must include agy's turn)
    engine
        .handle_envelope(Envelope::new(
            "sw1",
            "session.switch_provider",
            now_rfc3339(),
            json!({ "sessionId": "relay-1", "targetAgentId": "codex", "targetAgentName": "Codex" }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "p2",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "relay-1", "prompt": "Codex secret BETA-2" }),
        ))
        .await;
    wait_turn_done(&mut rx, "relay-1").await;

    // Switch codex -> grok (first visit: full handoff must include both agy and codex)
    engine
        .handle_envelope(Envelope::new(
            "sw2",
            "session.switch_provider",
            now_rfc3339(),
            json!({ "sessionId": "relay-1", "targetAgentId": "grok", "targetAgentName": "Grok" }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "p3",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "relay-1", "prompt": "Grok secret GAMMA-3" }),
        ))
        .await;
    wait_turn_done(&mut rx, "relay-1").await;

    // Switch grok -> agy (return visit: native session/resume + DELTA handoff of codex & grok!)
    engine
        .handle_envelope(Envelope::new(
            "sw3",
            "session.switch_provider",
            now_rfc3339(),
            json!({ "sessionId": "relay-1", "targetAgentId": "agy", "targetAgentName": "Antigravity" }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "p4",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "relay-1", "prompt": "What did Codex and Grok say?" }),
        ))
        .await;
    wait_turn_done(&mut rx, "relay-1").await;

    let recorded = prompts.lock().await.clone();
    assert_eq!(recorded.len(), 4);

    // Turn 1 (agy): clean prompt, no handoff wrapper
    assert_eq!(recorded[0].0, "agy");
    assert!(!recorded[0].1.contains("<polyglot_handoff_context>"));

    // Turn 2 (codex): full handoff with ALPHA-1 and Reply from agy
    assert_eq!(recorded[1].0, "codex");
    assert!(recorded[1].1.contains("## Previous Conversation Summary"));
    assert!(recorded[1].1.contains("Codeword ALPHA-1"));
    assert!(recorded[1].1.contains("Reply from agy"));

    // Turn 3 (grok): full handoff with both ALPHA-1 and BETA-2
    assert_eq!(recorded[2].0, "grok");
    assert!(recorded[2].1.contains("## Previous Conversation Summary"));
    assert!(recorded[2].1.contains("Codeword ALPHA-1"));
    assert!(recorded[2].1.contains("Codex secret BETA-2"));
    assert!(recorded[2].1.contains("Reply from codex"));

    // Turn 4 (agy return): resumed native agy session AND got DELTA-ONLY handoff
    // containing codex & grok turns WITHOUT duplicating ALPHA-1!
    let resumed = resumed_ids.lock().await.clone();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0], ("agy".to_string(), "acp-agy-1".to_string()));
    assert_eq!(recorded[3].0, "agy");
    assert!(recorded[3]
        .1
        .contains("## Updates Since Your Last Turn (via Other Provider)"));
    assert!(recorded[3].1.contains("Codex secret BETA-2"));
    assert!(recorded[3].1.contains("Reply from codex"));
    assert!(recorded[3].1.contains("Grok secret GAMMA-3"));
    assert!(recorded[3].1.contains("Reply from grok"));
    assert!(!recorded[3].1.contains("Codeword ALPHA-1"));

    // Title set on Turn 1 by agy MUST NOT be clobbered by codex, grok, or returning agy!
    engine
        .handle_envelope(Envelope::new(
            "sub-final",
            "session.subscribe",
            now_rfc3339(),
            json!({ "sessionId": "relay-1" }),
        ))
        .await;
    let final_snap = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let ev = rx.recv().await.unwrap();
            if ev.message_type == "session.snapshot"
                && ev.correlation_id.as_deref() == Some("sub-final")
            {
                break ev;
            }
        }
    })
    .await
    .expect("final snapshot");
    assert_eq!(final_snap.payload["header"]["title"], "Auto Title from agy");
}

#[tokio::test]
async fn provider_auth_logout_and_query_forward_env_overrides() {
    struct RecordingEnvFactory {
        recorded: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
    }

    impl AgentTransportFactory for RecordingEnvFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let recorded = Arc::clone(&self.recorded);
            let snapshot = env_overrides.clone();
            Box::pin(async move {
                recorded.lock().await.push(snapshot);
                let (client_read, mut server_write) = tokio::io::duplex(8192);
                let (server_read, client_write) = tokio::io::duplex(8192);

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
                        let resp = match frame.method.as_deref() {
                            Some("initialize") => json!({
                                "jsonrpc": "2.0",
                                "id": frame.id,
                                "result": {
                                    "protocolVersion": 1,
                                    "agentCapabilities": { "auth": { "logout": true } },
                                    "agentInfo": { "name": "MockEnvAgent", "version": "1.0.0" }
                                }
                            }),
                            Some("authenticate") | Some("logout") => json!({
                                "jsonrpc": "2.0",
                                "id": frame.id,
                                "result": {}
                            }),
                            Some("_test/ping") => json!({
                                "jsonrpc": "2.0",
                                "id": frame.id,
                                "result": { "pong": true }
                            }),
                            _ => continue,
                        };
                        if server_write
                            .write_all(format!("{resp}\n").as_bytes())
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                });

                let (peer, events) = JsonRpcPeer::spawn(client_read, client_write);
                Ok(ConnectedTransport {
                    peer,
                    events,
                    stderr: None,
                    child: None,
                })
            })
        }
    }

    let yaml = include_str!("../../../../../spec/providers/antigravity.yaml");
    let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-env-test".to_string(),
            node_name: "Env Test".to_string(),
            manifests: vec![manifest],
            ..Default::default()
        },
        Arc::new(RecordingEnvFactory {
            recorded: Arc::clone(&recorded),
        }),
    )
    .await
    .expect("engine");

    let mut rx = engine.subscribe_events();

    engine
        .handle_envelope(Envelope::new(
            "auth-1",
            "provider.auth",
            now_rfc3339(),
            json!({
                "providerId": "agy",
                "methodId": "api_key",
                "envOverrides": { "GEMINI_API_KEY": "secret-auth" }
            }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "logout-1",
            "provider.logout",
            now_rfc3339(),
            json!({
                "providerId": "agy",
                "envOverrides": { "HOME": "/tmp/user-isolated-home" }
            }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "query-1",
            "provider.query",
            now_rfc3339(),
            json!({
                "providerId": "agy",
                "extensionMethods": ["_test/ping"],
                "envOverrides": { "X_CUSTOM_TOKEN": "secret-query" }
            }),
        ))
        .await;

    let mut acks = BTreeMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while acks.len() < 3 && tokio::time::Instant::now() < deadline {
        if let Ok(Ok(ev)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            if ev.message_type == "ack" {
                if let Some(cid) = ev.correlation_id {
                    acks.insert(cid, ev.payload);
                }
            }
        }
    }
    assert!(acks.contains_key("auth-1"));
    assert!(acks.contains_key("logout-1"));
    assert!(acks.contains_key("query-1"));

    let seen = recorded.lock().await.clone();
    assert_eq!(seen.len(), 3);
    assert_eq!(
        seen[0].get("GEMINI_API_KEY").map(String::as_str),
        Some("secret-auth")
    );
    assert_eq!(
        seen[1].get("HOME").map(String::as_str),
        Some("/tmp/user-isolated-home")
    );
    assert_eq!(
        seen[2].get("X_CUSTOM_TOKEN").map(String::as_str),
        Some("secret-query")
    );
}

#[tokio::test]
async fn subscribe_up_to_date_reemits_pending_approvals_and_cancel_clears_them() {
    struct PendingApprovalMockFactory;

    impl AgentTransportFactory for PendingApprovalMockFactory {
        fn connect(
            &self,
            _manifest: &ProviderManifest,
            _workspace_path: &str,
            _env_overrides: &BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + '_>> {
            Box::pin(async {
                let (client_io, server_io) = tokio::io::duplex(64 * 1024);
                let (client_read, client_write) = tokio::io::split(client_io);
                let (server_read, mut server_write) = tokio::io::split(server_io);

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
                                        "agentCapabilities": {},
                                        "agentInfo": { "name": "MockAgent", "version": "1.0.0" }
                                    }
                                });
                                let _ =
                                    server_write.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            Some("session/new") => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "sessionId": "acp-cancel-1" }
                                });
                                let _ =
                                    server_write.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            Some("session/prompt") => {
                                let perm = json!({
                                    "jsonrpc": "2.0",
                                    "id": 99,
                                    "method": "session/request_permission",
                                    "params": {
                                        "sessionId": "acp-cancel-1",
                                        "toolCall": { "toolCallId": "tc-push", "title": "git push", "kind": "execute" },
                                        "options": [
                                            { "optionId": "allow_once", "name": "Allow", "kind": "allow_once" }
                                        ]
                                    }
                                });
                                let _ =
                                    server_write.write_all(format!("{perm}\n").as_bytes()).await;
                                let _ = server_write.flush().await;

                                let mut perm_reply = String::new();
                                let _ = reader.read_line(&mut perm_reply).await;
                                let reply_frame: JsonRpcFrame =
                                    serde_json::from_str(perm_reply.trim()).unwrap();
                                assert_eq!(
                                    reply_frame.result.unwrap()["outcome"]["outcome"],
                                    "cancelled"
                                );

                                let done = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "stopReason": "cancelled" }
                                });
                                let _ =
                                    server_write.write_all(format!("{done}\n").as_bytes()).await;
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
                    stderr: None,
                    child: None,
                })
            })
        }
    }

    let yaml = include_str!("../../../../../spec/providers/antigravity.yaml");
    let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-cancel-test".to_string(),
            node_name: "Cancel Test".to_string(),
            manifests: vec![manifest],
            ..Default::default()
        },
        Arc::new(PendingApprovalMockFactory),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    engine
        .handle_envelope(Envelope::new(
            "create-1",
            "session.create",
            now_rfc3339(),
            json!({ "agentId": "agy", "workspacePath": "/tmp/ws" }),
        ))
        .await;
    let session_id = loop {
        let ev = rx.recv().await.unwrap();
        if ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("create-1") {
            break ev.payload["session"]["id"].as_str().unwrap().to_string();
        }
    };

    engine
        .handle_envelope(Envelope::new(
            "prompt-1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": session_id, "prompt": "Push changes" }),
        ))
        .await;

    let mut approval_id = String::new();
    let mut latest_seq = 0u64;
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Ok(ev) = rx.recv().await {
            if ev.message_type == "session.delta" {
                if let Some(s) = ev.payload["seq"].as_u64() {
                    latest_seq = latest_seq.max(s);
                }
            } else if ev.message_type == "approval.requested" {
                approval_id = ev.payload["approvalId"].as_str().unwrap().to_string();
                break;
            }
        }
    })
    .await
    .expect("approval requested");
    assert!(!approval_id.is_empty());

    // Drain any flushed status delta to capture current seq.
    let current_seq = {
        let map = engine.inner.sessions.lock().await;
        map.get(&session_id).unwrap().state.seq
    };
    let _ = latest_seq;

    // Re-subscribing with fromSeq == current_seq hits UpToDate AND must re-emit approval.requested.
    engine
        .handle_envelope(Envelope::new(
            "sub-uptodate",
            "session.subscribe",
            now_rfc3339(),
            json!({ "sessionId": session_id, "fromSeq": current_seq }),
        ))
        .await;

    let mut saw_uptodate = false;
    let mut saw_reemitted_approval = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !(saw_uptodate && saw_reemitted_approval) {
            let ev = rx.recv().await.unwrap();
            if ev.message_type == "ack"
                && ev.correlation_id.as_deref() == Some("sub-uptodate")
                && ev.payload["detail"] == "up_to_date"
            {
                saw_uptodate = true;
            } else if ev.message_type == "approval.requested"
                && ev.payload["approvalId"] == approval_id
            {
                saw_reemitted_approval = true;
            }
        }
    })
    .await
    .expect("up_to_date + re-emitted approval.requested");

    // Cancelling the prompt must cancel the pending approval, emit approval.resolved,
    // and leave zero pending approvals in the engine.
    engine
        .handle_envelope(Envelope::new(
            "cancel-1",
            "prompt.cancel",
            now_rfc3339(),
            json!({ "sessionId": session_id }),
        ))
        .await;

    let mut saw_resolved = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Ok(ev) = rx.recv().await {
            if ev.message_type == "approval.resolved"
                && ev.payload["approvalId"] == approval_id
                && ev.payload["outcome"]["kind"] == "permission_cancelled"
            {
                saw_resolved = true;
                break;
            }
        }
    })
    .await
    .expect("approval.resolved on prompt.cancel");
    assert!(saw_resolved);
    assert!(engine.pending_approvals_for(&session_id).await.is_empty());
}

#[test]
fn remote_prompt_attachments_build_image_and_strip_base64_from_summary() {
    let raw = json!({
        "sessionId": "sess-img",
        "prompt": "Look at this screenshot",
        "attachments": [
            {
                "id": "att_img_1",
                "kind": "image",
                "displayName": "image.png",
                "mimeType": "image/png",
                "byteSize": 1234,
                "bytesBase64": "iVBORw0KGgoAAAANSUhEUg=="
            },
            {
                "id": "att_q_1",
                "kind": "quote",
                "displayName": "Quote",
                "sourceSessionId": "sess-img",
                "sourceEntryId": "msg_1",
                "turnIndex": 2,
                "agentId": "agy",
                "quotedText": "line 42"
            }
        ]
    });

    let req: PromptSendRequest =
        serde_json::from_value(raw).expect("deserialize PromptSendRequest with base64 image");
    assert!(req.blocks.is_empty());
    assert_eq!(req.attachments.len(), 2);

    let blocks = build_blocks_from_attachments(
        &req.prompt,
        &req.attachments,
        crate::config::RuntimeLimits::default().max_inline_image_bytes,
        &crate::config::HostPolicy::polyglot(),
    );
    assert_eq!(blocks.len(), 2);
    match &blocks[0] {
        ContentBlock::Text { text } => {
            assert!(text.contains("<polyglot_quote session_id=\"sess-img\" entry_id=\"msg_1\" turn=\"2\" agent=\"agy\">"));
            assert!(text.contains("line 42"));
            assert!(text.ends_with("Look at this screenshot"));
        }
        other => panic!("expected Text block at index 0, got {other:?}"),
    }
    match &blocks[1] {
        ContentBlock::Image {
            data,
            mime_type,
            uri,
        } => {
            assert_eq!(data, "iVBORw0KGgoAAAANSUhEUg==");
            assert_eq!(mime_type, "image/png");
            assert_eq!(uri, &None);
        }
        other => panic!("expected Image block at index 1, got {other:?}"),
    }

    let summaries: Vec<PromptAttachmentSummary> = req
        .attachments
        .into_iter()
        .map(PromptAttachmentInput::into_summary)
        .collect();
    let serialized = serde_json::to_string(&summaries).expect("serialize summaries");
    assert!(!serialized.contains("iVBORw0KGgo"));
    assert!(!serialized.contains("bytesBase64"));
    assert_eq!(summaries[0].display_name, "image.png");
}

#[test]
fn image_only_remote_prompt_strips_data_url_prefix_and_omits_empty_text() {
    let raw = json!({
        "sessionId": "sess-img-only",
        "prompt": "   ",
        "attachments": [
            {
                "kind": "image",
                "displayName": "shot.jpg",
                "bytesBase64": "data:image/jpeg;base64,/9j/4AAQSkZJRg=="
            }
        ]
    });
    let req: PromptSendRequest = serde_json::from_value(raw).expect("deserialize");
    let blocks = build_blocks_from_attachments(
        &req.prompt,
        &req.attachments,
        crate::config::RuntimeLimits::default().max_inline_image_bytes,
        &crate::config::HostPolicy::polyglot(),
    );
    assert_eq!(blocks.len(), 1);
    match &blocks[0] {
        ContentBlock::Image {
            data,
            mime_type,
            uri,
        } => {
            assert_eq!(data, "/9j/4AAQSkZJRg==");
            assert_eq!(mime_type, "image/jpeg");
            assert_eq!(uri, &None);
        }
        other => panic!("expected sole Image block, got {other:?}"),
    }
}

#[test]
fn staged_image_attachment_sniffs_real_magic_header_over_mislabeled_extension() {
    let dir =
        std::env::temp_dir().join(format!("acpd_img_sniff_{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(&dir).expect("mkdir");
    // Real PNG header saved under a misleading `.jpg` filename (common on mobile gallery apps).
    let png_bytes: &[u8] = &[
        0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, b'I', b'H', b'D',
        b'R',
    ];
    let mislabeled = dir.join("0AC0712DC78F34CFA94257BB.jpg");
    std::fs::write(&mislabeled, png_bytes).expect("write png bytes");

    let raw = json!({
        "sessionId": "sess-img-sniff",
        "prompt": "?",
        "attachments": [
            {
                "kind": "image",
                "displayName": "0AC0712DC78F34CFA94257BB.jpg",
                "path": mislabeled.to_string_lossy(),
                "mimeType": "image/jpeg",
                "byteSize": png_bytes.len()
            }
        ]
    });
    let req: PromptSendRequest = serde_json::from_value(raw).expect("deserialize");
    let blocks = build_blocks_from_attachments(
        &req.prompt,
        &req.attachments,
        crate::config::RuntimeLimits::default().max_inline_image_bytes,
        &crate::config::HostPolicy::polyglot(),
    );
    let _ = std::fs::remove_dir_all(&dir);

    assert_eq!(blocks.len(), 2);
    match &blocks[1] {
        ContentBlock::Image {
            data,
            mime_type,
            uri,
        } => {
            assert_eq!(mime_type, "image/png");
            assert_eq!(data, &crate::transfer::base64_encode(png_bytes));
            assert!(uri.as_deref().is_some_and(|u| u.starts_with("file://")));
        }
        other => panic!("expected Image block at index 1, got {other:?}"),
    }
}

#[tokio::test]
async fn switch_provider_clears_previous_provider_model_label_when_resume_omits_config_options() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    struct ModelSwitchFactory;
    impl AgentTransportFactory for ModelSwitchFactory {
        fn connect<'a>(
            &'a self,
            manifest: &'a ProviderManifest,
            _cwd: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let agent_id = manifest.id.clone();
            Box::pin(async move {
                let (client_r, mut server_w) = tokio::io::duplex(64 * 1024);
                let (server_r, client_w) = tokio::io::duplex(64 * 1024);

                tokio::spawn(async move {
                    let mut reader = BufReader::new(server_r);
                    let mut line = String::new();
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let msg: Value = match serde_json::from_str(line.trim()) {
                            Ok(v) => v,
                            Err(_) => {
                                line.clear();
                                continue;
                            }
                        };
                        line.clear();
                        let id = msg.get("id").cloned();
                        let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
                        match method {
                            "initialize" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": {
                                            "loadSession": false,
                                            "sessionCapabilities": { "resume": {} }
                                        },
                                        "agentInfo": { "name": agent_id, "version": "1.0.0" }
                                    }
                                });
                                let _ = server_w.write_all(format!("{}\n", resp).as_bytes()).await;
                            }
                            "session/new" => {
                                let config_options = if agent_id == "agy" {
                                    json!([{
                                        "id": "model",
                                        "category": "model",
                                        "name": "Model",
                                        "currentValue": "gemini-4-neon",
                                        "options": [{ "value": "gemini-4-neon", "name": "Gemini 4 Neon" }]
                                    }])
                                } else {
                                    json!([{
                                        "id": "model",
                                        "category": "model",
                                        "name": "Model",
                                        "currentValue": "gpt-6.2-sol",
                                        "options": [{ "value": "gpt-6.2-sol", "name": "6.2 Sol" }]
                                    }])
                                };
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "sessionId": format!("acp-{agent_id}-1"),
                                        "configOptions": config_options
                                    }
                                });
                                let _ = server_w.write_all(format!("{}\n", resp).as_bytes()).await;
                            }
                            "session/resume" => {
                                // Intentionally omit `configOptions` on resume to reproduce
                                // the stale "Codex · Gemini 4 Neon" bug.
                                let sid =
                                    msg["params"]["sessionId"].as_str().unwrap_or("acp-resumed");
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": sid }
                                });
                                let _ = server_w.write_all(format!("{}\n", resp).as_bytes()).await;
                            }
                            "session/prompt" => {
                                let sid = msg["params"]["sessionId"].as_str().unwrap_or("s");
                                let notif = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": sid,
                                        "update": {
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": format!("Hi from {agent_id}") }
                                        }
                                    }
                                });
                                let _ = server_w.write_all(format!("{}\n", notif).as_bytes()).await;
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "stopReason": "end_turn" }
                                });
                                let _ = server_w.write_all(format!("{}\n", resp).as_bytes()).await;
                            }
                            _ => {}
                        }
                        let _ = server_w.flush().await;
                    }
                });

                let (peer, events) = JsonRpcPeer::spawn(client_r, client_w);
                Ok(ConnectedTransport {
                    peer,
                    events,
                    child: None,
                    stderr: None,
                })
            })
        }
    }

    let make_manifest = |id: &str, name: &str, kind: &str| {
        load_provider_manifest_str(
            &format!(
                r#"
schema_version: 1
id: {id}
name: {name}
provider_kind: {kind}
launch:
  command: {id}
  args: ["acp"]
"#
            ),
            id,
        )
        .unwrap()
    };

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "switch-node".into(),
            node_name: "Switch Test".into(),
            node_kind: NodeKind::Desktop,
            providers_dir: None,
            manifests: vec![
                make_manifest("codex", "Codex", "codex"),
                make_manifest("agy", "Antigravity", "antigravity"),
            ],
            coalesce_window_ms: 8,
            ..EngineConfig::default()
        },
        Arc::new(ModelSwitchFactory),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    async fn wait_done(rx: &mut broadcast::Receiver<Envelope>, sid: &str) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Ok(ev) = rx.recv().await {
                if ev.message_type == "session.delta"
                    && ev.payload["sessionId"] == sid
                    && ev.payload["ops"].as_array().is_some_and(|ops| {
                        ops.iter()
                            .any(|o| o["op"] == "status_update" && o["activityState"] == "done")
                    })
                {
                    break;
                }
            }
        })
        .await
        .expect("turn done");
    }

    // 1. Start on codex -> caches "6.2 Sol"
    engine
        .handle_envelope(Envelope::new(
            "c1",
            "session.create",
            now_rfc3339(),
            json!({ "sessionId": "sw-model-1", "agentId": "codex", "workspacePath": "/repo" }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "p1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "sw-model-1", "prompt": "Where are you?" }),
        ))
        .await;
    wait_done(&mut rx, "sw-model-1").await;

    // 2. Switch to agy -> becomes "Gemini 4 Neon"
    engine
        .handle_envelope(Envelope::new(
            "sw1",
            "session.switch_provider",
            now_rfc3339(),
            json!({ "sessionId": "sw-model-1", "targetAgentId": "agy", "targetAgentName": "Antigravity" }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "p2",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "sw-model-1", "prompt": "Meow" }),
        ))
        .await;
    wait_done(&mut rx, "sw-model-1").await;

    // 3. Switch back to codex (whose session/resume omits configOptions)
    engine
        .handle_envelope(Envelope::new(
            "sw2",
            "session.switch_provider",
            now_rfc3339(),
            json!({ "sessionId": "sw-model-1", "targetAgentId": "codex", "targetAgentName": "Codex" }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "p3",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "sw-model-1", "prompt": "Imitate gemini" }),
        ))
        .await;
    wait_done(&mut rx, "sw-model-1").await;

    let map = engine.inner.sessions.lock().await;
    let sess = map.get("sw-model-1").expect("session");
    assert_eq!(sess.state.header.agent_id, "codex");
    assert_ne!(
        sess.state.header.current_model_label.as_deref(),
        Some("Gemini 4 Neon"),
        "codex must never inherit previous provider's Gemini 4 Neon model label"
    );
    assert_eq!(
        sess.state.header.current_model_label.as_deref(),
        Some("6.2 Sol")
    );
    let last_assistant = sess
        .state
        .entries
        .iter()
        .rev()
        .find_map(|e| match e {
            TranscriptEntry::AssistantMessage {
                agent_id,
                model_label,
                ..
            } => Some((agent_id.clone(), model_label.clone())),
            _ => None,
        })
        .expect("last assistant message");
    assert_eq!(last_assistant.0.as_deref(), Some("codex"));
    assert_eq!(last_assistant.1.as_deref(), Some("6.2 Sol"));
}

#[test]
fn cross_turn_quote_attachment_preserves_comment_and_turn_range() {
    let raw = json!({
        "sessionId": "sess-quote-bind",
        "prompt": "Overall follow-up",
        "attachments": [
            {
                "kind": "quote",
                "displayName": "Turn 1–2: First line...",
                "sourceSessionId": "sess-quote-bind",
                "sourceEntryId": "a-1",
                "sourceEntryIds": ["a-1", "u-2", "a-2"],
                "turnIndex": 1,
                "endTurnIndex": 2,
                "agentId": "agy,codex",
                "quotedText": "First line\n\nSecond turn line",
                "comment": "Please unify these two steps"
            }
        ]
    });
    let req: PromptSendRequest = serde_json::from_value(raw).expect("deserialize");
    let blocks = build_blocks_from_attachments(
        &req.prompt,
        &req.attachments,
        crate::config::RuntimeLimits::default().max_inline_image_bytes,
        &crate::config::HostPolicy::polyglot(),
    );
    assert_eq!(blocks.len(), 1);
    let ContentBlock::Text { text } = &blocks[0] else {
        panic!("expected text block");
    };
    assert!(text.contains(r#"entry_id="a-1""#));
    assert!(text.contains(r#"entry_ids="a-1,u-2,a-2""#));
    assert!(text.contains(r#"turns="1-2""#));
    assert!(text.contains(
        "First line\n\nSecond turn line\n</polyglot_quote>\nComment: Please unify these two steps"
    ));
    assert!(text.ends_with("Overall follow-up"));

    let summary = req.attachments.into_iter().next().unwrap().into_summary();
    assert_eq!(summary.turn_index, Some(1));
    assert_eq!(summary.end_turn_index, Some(2));
    assert_eq!(summary.source_entry_ids, vec!["a-1", "u-2", "a-2"]);
    assert_eq!(
        summary.comment.as_deref(),
        Some("Please unify these two steps")
    );
}

#[tokio::test]
async fn dual_track_compaction_forwards_native_env_runs_post_turn_auto_compact_and_manual_compact()
{
    use std::sync::Mutex as StdMutex;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let captured_env: Arc<StdMutex<BTreeMap<String, String>>> =
        Arc::new(StdMutex::new(BTreeMap::new()));
    let captured_prompts: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
    let captured_init_caps: Arc<StdMutex<Option<Value>>> = Arc::new(StdMutex::new(None));

    struct CompactMockFactory {
        env_out: Arc<StdMutex<BTreeMap<String, String>>>,
        prompts_out: Arc<StdMutex<Vec<String>>>,
        caps_out: Arc<StdMutex<Option<Value>>>,
    }

    impl AgentTransportFactory for CompactMockFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            *self.env_out.lock().unwrap() = env_overrides.clone();
            let prompts_out = self.prompts_out.clone();
            let caps_out = self.caps_out.clone();
            Box::pin(async move {
                let (client_read, mut server_write) = tokio::io::duplex(64 * 1024);
                let (client_write, server_read) = tokio::io::duplex(64 * 1024);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(server_read);
                    let mut line = String::new();
                    while let Ok(n) = reader.read_line(&mut line).await {
                        if n == 0 {
                            break;
                        }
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
                                *caps_out.lock().unwrap() = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p.get("clientCapabilities"))
                                    .cloned();
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": {},
                                        "agentInfo": { "name": "Mock AGY", "version": "1.6.0" }
                                    }
                                });
                                let _ =
                                    server_write.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            Some("session/new") => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "sessionId": "acp-compact-1" }
                                });
                                let _ =
                                    server_write.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            Some("session/prompt") => {
                                let prompt_text = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p.get("prompt"))
                                    .and_then(Value::as_array)
                                    .and_then(|arr| arr.first())
                                    .and_then(|b| b.get("text"))
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_string();
                                prompts_out.lock().unwrap().push(prompt_text.clone());

                                if prompt_text.starts_with("/compact") {
                                    let reduced = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-compact-1",
                                            "update": {
                                                "sessionUpdate": "usage_update",
                                                "used": 32000,
                                                "size": 1048576
                                            }
                                        }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{reduced}\n").as_bytes())
                                        .await;
                                    let done = json!({
                                        "jsonrpc": "2.0",
                                        "id": frame.id,
                                        "result": { "stopReason": "end_turn" }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{done}\n").as_bytes())
                                        .await;
                                } else {
                                    let chunk = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-compact-1",
                                            "update": {
                                                "sessionUpdate": "agent_message_chunk",
                                                "content": { "type": "text", "text": "Heavy reply." }
                                            }
                                        }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{chunk}\n").as_bytes())
                                        .await;
                                    // Usage crosses 200K policy threshold!
                                    let usage = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-compact-1",
                                            "update": {
                                                "sessionUpdate": "usage_update",
                                                "used": 215000,
                                                "size": 1048576
                                            }
                                        }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{usage}\n").as_bytes())
                                        .await;
                                    let done = json!({
                                        "jsonrpc": "2.0",
                                        "id": frame.id,
                                        "result": {
                                            "stopReason": "end_turn",
                                            "usage": {
                                                "inputTokens": 20000,
                                                "cachedReadTokens": 180000,
                                                "cachedWriteTokens": 0,
                                                "outputTokens": 150,
                                                "thoughtTokens": 50,
                                                "totalTokens": 200150
                                            }
                                        }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{done}\n").as_bytes())
                                        .await;
                                }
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
                    stderr: None,
                    child: None,
                })
            })
        }
    }

    let yaml = include_str!("../../../../../spec/providers/antigravity.yaml");
    let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-compact-test".to_string(),
            node_name: "Compact Test".to_string(),
            manifests: vec![manifest],
            ..Default::default()
        },
        Arc::new(CompactMockFactory {
            env_out: captured_env.clone(),
            prompts_out: captured_prompts.clone(),
            caps_out: captured_init_caps.clone(),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    engine
        .handle_envelope(Envelope::new(
            "create-compact",
            "session.create",
            now_rfc3339(),
            json!({
                "agentId": "agy",
                "workspacePath": "/workspace/demo",
                "compactionPolicy": {
                    "postTurnAutoCompact": true,
                    "budgetTokens": 200000,
                    "forwardNativeEnv": true
                }
            }),
        ))
        .await;
    let session_id = loop {
        let ev = rx.recv().await.unwrap();
        if ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("create-compact") {
            break ev.payload["session"]["id"].as_str().unwrap().to_string();
        }
    };

    engine
        .handle_envelope(Envelope::new(
            "prompt-heavy",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": session_id, "prompt": "Analyze repository" }),
        ))
        .await;

    // Wait for post-turn auto-compaction to complete and shrink context back to 32K.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let s = map.get(&session_id).unwrap();
                s.state.usage.context_used == 32_000
                    && !s.compacting
                    && !s.state.usage.compaction_in_progress
            };
            if done {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("post-turn auto-compaction settled");

    // Verify Track 1 native env passthrough & ACP v1 compaction capability opt-in.
    assert_eq!(
        captured_env
            .lock()
            .unwrap()
            .get("AGY_CLI_AUTO_COMPACT_OVERRIDE")
            .map(String::as_str),
        Some("200000")
    );
    assert!(captured_init_caps
        .lock()
        .unwrap()
        .as_ref()
        .and_then(|c| c.get("session"))
        .and_then(|s| s.get("compaction"))
        .is_some());

    // Verify Track 2 sent `/compact` automatically after the heavy turn + computed 90% cache hit.
    {
        let prompts = captured_prompts.lock().unwrap();
        assert_eq!(prompts.len(), 2);
        assert_eq!(prompts[1], "/compact");
    }
    {
        let map = engine.inner.sessions.lock().await;
        let s = map.get(&session_id).unwrap();
        assert_eq!(s.state.usage.effective_compact_limit, Some(200_000));
        assert!((s.state.usage.last_turn_cache_hit_ratio.unwrap() - 0.9).abs() < 1e-6);
        assert!((s.state.usage.session_cache_hit_ratio.unwrap() - 0.9).abs() < 1e-6);
        assert!(s.state.entries.iter().any(|e| matches!(
            e,
            TranscriptEntry::Compaction {
                status: crate::acp::CompactionStatus::Completed,
                trigger: crate::acp::CompactionTrigger::Auto,
                tokens_before: Some(215_000),
                tokens_after: Some(32_000),
                ..
            }
        )));
    }
}

#[tokio::test]
async fn compaction_queues_concurrent_prompts_prevents_inflated_reloop_and_records_cancelled() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex as StdMutex;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let captured_prompts: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let in_flight = Arc::new(AtomicUsize::new(0));
    let compact_started = Arc::new(tokio::sync::Notify::new());
    let release_compact = Arc::new(tokio::sync::Notify::new());

    struct SerializedCompactMockFactory {
        prompts_out: Arc<StdMutex<Vec<String>>>,
        in_flight: Arc<AtomicUsize>,
        max_in_flight: Arc<AtomicUsize>,
        compact_started: Arc<tokio::sync::Notify>,
        release_compact: Arc<tokio::sync::Notify>,
    }

    impl AgentTransportFactory for SerializedCompactMockFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let prompts_out = self.prompts_out.clone();
            let in_flight = self.in_flight.clone();
            let max_in_flight = self.max_in_flight.clone();
            let compact_started = self.compact_started.clone();
            let release_compact = self.release_compact.clone();
            Box::pin(async move {
                let (client_read, mut server_write) = tokio::io::duplex(64 * 1024);
                let (client_write, server_read) = tokio::io::duplex(64 * 1024);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(server_read);
                    let mut line = String::new();
                    let mut compact_count = 0usize;
                    while let Ok(n) = reader.read_line(&mut line).await {
                        if n == 0 {
                            break;
                        }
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
                                        "agentCapabilities": {},
                                        "agentInfo": { "name": "Mock AGY", "version": "1.6.0" }
                                    }
                                });
                                let _ =
                                    server_write.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            Some("session/new") => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "sessionId": "acp-compact-serial" }
                                });
                                let _ =
                                    server_write.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            Some("session/prompt") => {
                                let cur = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                                max_in_flight.fetch_max(cur, Ordering::SeqCst);

                                let prompt_text = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p.get("prompt"))
                                    .and_then(Value::as_array)
                                    .and_then(|arr| arr.first())
                                    .and_then(|b| b.get("text"))
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_string();
                                prompts_out.lock().unwrap().push(prompt_text.clone());

                                if prompt_text.starts_with("/compact") {
                                    compact_count += 1;
                                    if compact_count == 1 {
                                        compact_started.notify_one();
                                        release_compact.notified().await;
                                        // Simulate upstream emitting an inflated summarization-call usage_update
                                        // (231,591 -> 238,090) without shrinking before returning.
                                        let inflated = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-compact-serial",
                                                "update": {
                                                    "sessionUpdate": "usage_update",
                                                    "used": 238090,
                                                    "size": 1048576
                                                }
                                            }
                                        });
                                        let _ = server_write
                                            .write_all(format!("{inflated}\n").as_bytes())
                                            .await;
                                        let done = json!({
                                            "jsonrpc": "2.0",
                                            "id": frame.id,
                                            "result": { "stopReason": "end_turn" }
                                        });
                                        let _ = server_write
                                            .write_all(format!("{done}\n").as_bytes())
                                            .await;
                                    } else {
                                        let done = json!({
                                            "jsonrpc": "2.0",
                                            "id": frame.id,
                                            "result": { "stopReason": "cancelled" }
                                        });
                                        let _ = server_write
                                            .write_all(format!("{done}\n").as_bytes())
                                            .await;
                                    }
                                } else if prompt_text == "Heavy turn" {
                                    let usage = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-compact-serial",
                                            "update": {
                                                "sessionUpdate": "usage_update",
                                                "used": 231591,
                                                "size": 1048576
                                            }
                                        }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{usage}\n").as_bytes())
                                        .await;
                                    let done = json!({
                                        "jsonrpc": "2.0",
                                        "id": frame.id,
                                        "result": { "stopReason": "end_turn" }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{done}\n").as_bytes())
                                        .await;
                                } else {
                                    // Follow-up prompt runs strictly after compaction finishes;
                                    // usage remains at 238090 and MUST NOT re-trigger auto-compact.
                                    let chunk = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-compact-serial",
                                            "update": {
                                                "sessionUpdate": "agent_message_chunk",
                                                "content": { "type": "text", "text": "Follow-up handled cleanly." }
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
                                    let _ = server_write
                                        .write_all(format!("{done}\n").as_bytes())
                                        .await;
                                }
                                in_flight.fetch_sub(1, Ordering::SeqCst);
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

    let yaml = include_str!("../../../../../spec/providers/antigravity.yaml");
    let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-compact-serial".to_string(),
            node_name: "Compact Serial Test".to_string(),
            manifests: vec![manifest],
            ..Default::default()
        },
        Arc::new(SerializedCompactMockFactory {
            prompts_out: captured_prompts.clone(),
            in_flight: in_flight.clone(),
            max_in_flight: max_in_flight.clone(),
            compact_started: compact_started.clone(),
            release_compact: release_compact.clone(),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    engine
        .handle_envelope(Envelope::new(
            "create-serial",
            "session.create",
            now_rfc3339(),
            json!({
                "agentId": "agy",
                "workspacePath": "/tmp/acme/demo-app",
                "compactionPolicy": {
                    "postTurnAutoCompact": true,
                    "budgetTokens": 200000,
                    "forwardNativeEnv": true
                }
            }),
        ))
        .await;
    let session_id = loop {
        let ev = rx.recv().await.unwrap();
        if ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("create-serial") {
            break ev.payload["session"]["id"].as_str().unwrap().to_string();
        }
    };

    engine
        .handle_envelope(Envelope::new(
            "p1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": session_id, "prompt": "Heavy turn" }),
        ))
        .await;

    // Wait until post-turn auto-compaction is actively in-flight on the upstream session.
    tokio::time::timeout(Duration::from_secs(5), compact_started.notified())
        .await
        .expect("auto-compaction started");

    // Send a follow-up prompt WHILE compaction is active; it MUST queue rather than collide.
    engine
        .handle_envelope(Envelope::new(
            "p2",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": session_id, "prompt": "Follow-up during compact" }),
        ))
        .await;
    let p2_ack = loop {
        let ev = rx.recv().await.unwrap();
        if ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("p2") {
            break ev;
        }
    };
    assert_eq!(p2_ack.payload["detail"].as_str(), Some("queued"));

    // Release compaction; queued follow-up must automatically drain and finish with zero re-compact.
    release_compact.notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let s = map.get(&session_id).unwrap();
                !s.compacting
                    && s.state.header.status == SessionStatus::Idle
                    && s.state.entries.iter().any(|e| {
                        matches!(
                            e,
                            TranscriptEntry::AssistantMessage { text, .. }
                                if text.contains("Follow-up handled cleanly.")
                        )
                    })
            };
            if done {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("queued follow-up drained cleanly after compaction");

    assert_eq!(max_in_flight.load(Ordering::SeqCst), 1);
    {
        let prompts = captured_prompts.lock().unwrap();
        assert_eq!(
            *prompts,
            vec!["Heavy turn", "/compact", "Follow-up during compact"]
        );
    }
    {
        let map = engine.inner.sessions.lock().await;
        let s = map.get(&session_id).unwrap();
        // Inflated intermediate usage_update (238,090 > 231,591) must NOT be recorded as tokens_after.
        assert!(s.state.entries.iter().any(|e| matches!(
            e,
            TranscriptEntry::Compaction {
                status: crate::acp::CompactionStatus::Completed,
                trigger: crate::acp::CompactionTrigger::Auto,
                tokens_before: Some(231_591),
                tokens_after: None,
                ..
            }
        )));
    }

    // Trigger manual compaction that upstream returns with StopReason::Cancelled;
    // entry MUST record CompactionStatus::Cancelled rather than Completed.
    engine
        .handle_envelope(Envelope::new(
            "manual-cancel",
            "session.compact",
            now_rfc3339(),
            json!({ "sessionId": session_id }),
        ))
        .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let s = map.get(&session_id).unwrap();
                !s.compacting
                    && s.state.entries.iter().any(|e| {
                        matches!(
                            e,
                            TranscriptEntry::Compaction {
                                status: crate::acp::CompactionStatus::Cancelled,
                                trigger: crate::acp::CompactionTrigger::Manual,
                                ..
                            }
                        )
                    })
            };
            if done {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("cancelled manual compaction recorded Cancelled status");
}

#[tokio::test]
async fn compaction_ignores_inflated_summarization_usage_and_marks_pending_refresh_until_next_turn()
{
    struct PendingRefreshMockFactory;

    impl AgentTransportFactory for PendingRefreshMockFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = crate::error::Result<ConnectedTransport>> + Send + 'a>>
        {
            Box::pin(async move {
                let (client_read, mut server_write) = tokio::io::duplex(64 * 1024);
                let (server_read, client_write) = tokio::io::duplex(64 * 1024);
                tokio::spawn(async move {
                    let mut lines = tokio::io::BufReader::new(server_read).lines();
                    let mut turn = 0u32;
                    while let Ok(Some(line)) = lines.next_line().await {
                        let Ok(frame) = serde_json::from_str::<crate::acp::JsonRpcFrame>(&line)
                        else {
                            continue;
                        };
                        match frame.method.as_deref() {
                            Some("initialize") => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "protocolVersion": 1 }
                                });
                                let _ =
                                    server_write.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            Some("session/new") => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "sessionId": "acp-pending-refresh" }
                                });
                                let _ =
                                    server_write.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            Some("session/prompt") => {
                                turn += 1;
                                let text = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p["prompt"][0]["text"].as_str())
                                    .unwrap_or_default()
                                    .to_string();
                                let (used, reply) = if text == "/compact" {
                                    (415_154u64, "Compacted.")
                                } else if turn == 1 {
                                    (409_994u64, "Heavy reply.")
                                } else {
                                    (34_323u64, "Post-compaction reply.")
                                };
                                let usage = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "acp-pending-refresh",
                                        "update": {
                                            "sessionUpdate": "usage_update",
                                            "used": used,
                                            "size": 1_000_000
                                        }
                                    }
                                });
                                let _ = server_write
                                    .write_all(format!("{usage}\n").as_bytes())
                                    .await;
                                let chunk = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "acp-pending-refresh",
                                        "update": {
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": reply }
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
                                let _ =
                                    server_write.write_all(format!("{done}\n").as_bytes()).await;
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

    let yaml = include_str!("../../../../../spec/providers/antigravity.yaml");
    let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-pending-refresh".to_string(),
            node_name: "Pending Refresh Test".to_string(),
            manifests: vec![manifest],
            ..Default::default()
        },
        Arc::new(PendingRefreshMockFactory),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    engine
        .handle_envelope(Envelope::new(
            "create-pending",
            "session.create",
            now_rfc3339(),
            json!({
                "agentId": "agy",
                "workspacePath": "/tmp/acme/demo-app",
                "compactionPolicy": {
                    "postTurnAutoCompact": true,
                    "budgetTokens": 200000,
                    "forwardNativeEnv": true
                }
            }),
        ))
        .await;
    let session_id = loop {
        let ev = rx.recv().await.unwrap();
        if ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("create-pending") {
            break ev.payload["session"]["id"].as_str().unwrap().to_string();
        }
    };

    engine
        .handle_envelope(Envelope::new(
            "p-heavy",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": session_id, "prompt": "Heavy turn" }),
        ))
        .await;

    // Wait for auto-compaction to complete cleanly.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let s = map.get(&session_id).unwrap();
                !s.compacting
                    && s.state.entries.iter().any(|e| {
                        matches!(
                            e,
                            TranscriptEntry::Compaction {
                                status: crate::acp::CompactionStatus::Completed,
                                ..
                            }
                        )
                    })
            };
            if done {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("auto-compaction settled");

    // Context usage must NOT stay inflated at 415,154; it resets to 0 with pending-refresh flag.
    {
        let map = engine.inner.sessions.lock().await;
        let s = map.get(&session_id).unwrap();
        assert_eq!(s.state.usage.context_used, 0);
        assert!(s.state.usage.context_usage_pending_refresh);
        assert_eq!(s.state.usage.effective_compact_limit, Some(200_000));
    }

    // Next normal turn clears pending-refresh and restores the real post-compaction token count.
    engine
        .handle_envelope(Envelope::new(
            "p-next",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": session_id, "prompt": "Next turn" }),
        ))
        .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let s = map.get(&session_id).unwrap();
                s.state.header.status == SessionStatus::Idle
                    && s.state.entries.iter().any(|e| {
                        matches!(
                            e,
                            TranscriptEntry::AssistantMessage { text, .. }
                                if text.contains("Post-compaction reply.")
                        )
                    })
            };
            if done {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("post-compaction turn completed");

    {
        let map = engine.inner.sessions.lock().await;
        let s = map.get(&session_id).unwrap();
        assert_eq!(s.state.usage.context_used, 34_323);
        assert!(!s.state.usage.context_usage_pending_refresh);
    }
}

#[tokio::test]
async fn hydrate_with_usage_and_update_compaction_policy_updates_effective_limit_immediately() {
    struct UnusedFactory;

    impl AgentTransportFactory for UnusedFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = crate::error::Result<ConnectedTransport>> + Send + 'a>>
        {
            Box::pin(async move { Err(crate::error::AcpdError::Protocol("unused".to_string())) })
        }
    }

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-hydrate-usage".to_string(),
            node_name: "Hydrate Usage Test".to_string(),
            manifests: vec![fake_manifest("agy")],
            ..Default::default()
        },
        Arc::new(UnusedFactory),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    engine
        .handle_envelope(Envelope::new(
            "hyd-1",
            "session.hydrate",
            now_rfc3339(),
            json!({
                "sessionId": "sess-hydrate-usage",
                "agentId": "agy",
                "workspacePath": "/tmp/acme/demo-app",
                "title": "Hydrated usage",
                "usage": {
                    "contextUsed": 116000,
                    "contextSize": 1000000,
                    "effectiveCompactLimit": 200000
                },
                "compactionPolicy": {
                    "postTurnAutoCompact": true,
                    "budgetPercent": 25,
                    "forwardNativeEnv": true
                }
            }),
        ))
        .await;
    loop {
        let ev = rx.recv().await.unwrap();
        if ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("hyd-1") {
            break;
        }
    }
    {
        let map = engine.inner.sessions.lock().await;
        let s = map.get("sess-hydrate-usage").unwrap();
        assert_eq!(s.state.usage.context_size, 1_000_000);
        assert_eq!(s.state.usage.effective_compact_limit, Some(250_000));
    }

    // Switching back to native default must clear effective_compact_limit and emit UsageUpdate immediately.
    engine
        .handle_envelope(Envelope::new(
            "upd-native",
            "session.update",
            now_rfc3339(),
            json!({
                "sessionId": "sess-hydrate-usage",
                "compactionPolicy": {
                    "postTurnAutoCompact": false,
                    "forwardNativeEnv": false
                }
            }),
        ))
        .await;
    let mut saw_cleared_usage = false;
    tokio::time::timeout(Duration::from_secs(2), async {
        while let Ok(ev) = rx.recv().await {
            if ev.message_type == "session.delta" {
                if let Some(ops) = ev.payload["ops"].as_array() {
                    if ops.iter().any(|op| {
                        op["op"] == "usage_update" && op["usage"]["effectiveCompactLimit"].is_null()
                    }) {
                        saw_cleared_usage = true;
                        break;
                    }
                }
            }
        }
    })
    .await
    .expect("received immediate UsageUpdate delta clearing effectiveCompactLimit");
    assert!(saw_cleared_usage);
}

#[tokio::test]
async fn slash_compact_captures_streamed_summary_without_orphan_messages_and_idle_policy_keeps_live_handle(
) {
    struct SlashCompactStreamFactory;

    impl AgentTransportFactory for SlashCompactStreamFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = crate::error::Result<ConnectedTransport>> + Send + 'a>>
        {
            Box::pin(async move {
                let (client_read, mut agent_write) = tokio::io::duplex(64 * 1024);
                let (mut agent_read, client_write) = tokio::io::duplex(64 * 1024);

                tokio::spawn(async move {
                    let mut lines = BufReader::new(&mut agent_read).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        let frame: JsonRpcFrame = serde_json::from_str(&line).expect("json-rpc");
                        let Some(method) = frame.method.as_deref() else {
                            continue;
                        };
                        let id = frame.id.clone().map(|v| json!(v)).unwrap_or(json!(0));
                        let resp = match method {
                            "initialize" => json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "protocolVersion": 1,
                                    "agentCapabilities": { "loadSession": false },
                                    "agentInfo": { "name": "mock-slash-compact", "version": "1.0.0" }
                                }
                            }),
                            "session/new" => json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "sessionId": "acp-slash-compact-1" }
                            }),
                            "session/prompt" => {
                                let text = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p.get("prompt"))
                                    .and_then(|v| v.as_array())
                                    .and_then(|a| a.first())
                                    .and_then(|b| b.get("text"))
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("");
                                if text.starts_with("/compact") {
                                    // Emit thought + message chunks during `/compact` fallback without native `compaction_update`.
                                    for upd in [
                                        json!({
                                            "sessionUpdate": "agent_thought_chunk",
                                            "content": { "type": "text", "text": "internal summarizing..." }
                                        }),
                                        json!({
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": "Compacted: " }
                                        }),
                                        json!({
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": "kept key decisions." }
                                        }),
                                    ] {
                                        let notif = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-slash-compact-1",
                                                "update": upd
                                            }
                                        });
                                        let _ = agent_write
                                            .write_all(format!("{notif}\n").as_bytes())
                                            .await;
                                    }
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": { "stopReason": "end_turn" }
                                    })
                                } else {
                                    let usage = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-slash-compact-1",
                                            "update": {
                                                "sessionUpdate": "usage_update",
                                                "used": 180000,
                                                "size": 1000000
                                            }
                                        }
                                    });
                                    let msg = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-slash-compact-1",
                                            "update": {
                                                "sessionUpdate": "agent_message_chunk",
                                                "content": { "type": "text", "text": "Normal reply." }
                                            }
                                        }
                                    });
                                    let _ = agent_write
                                        .write_all(format!("{usage}\n{msg}\n").as_bytes())
                                        .await;
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": { "stopReason": "end_turn" }
                                    })
                                }
                            }
                            _ => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
                        };
                        let _ = agent_write.write_all(format!("{resp}\n").as_bytes()).await;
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
            manifests: vec![manifest],
            coalesce_window_ms: 1,
            ..EngineConfig::default()
        },
        Arc::new(SlashCompactStreamFactory),
    )
    .await
    .expect("engine");

    // Verify AgentDescriptor advertises provider compaction env metadata from YAML manifest.
    let reg = engine.build_node_register_envelope().await;
    let agy_desc = reg.payload["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["id"] == "agy")
        .expect("agy agent descriptor");
    assert_eq!(
        agy_desc["nativeAutoCompactEnvVar"],
        json!("AGY_CLI_AUTO_COMPACT_OVERRIDE")
    );
    assert_eq!(agy_desc["nativeAutoCompactSupportsPercent"], json!(true));

    let mut rx = engine.subscribe_events();
    engine
        .handle_envelope(Envelope::new(
            "c-1",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "sess-slash-capture",
                "agentId": "agy",
                "workspacePath": "/tmp/acme/demo-app"
            }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "p-1",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "sess-slash-capture",
                "prompt": "Hello"
            }),
        ))
        .await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while let Ok(ev) = rx.recv().await {
            if ev.message_type == "session.delta"
                && ev.payload["ops"].as_array().is_some_and(|ops| {
                    ops.iter()
                        .any(|op| op["op"] == "status_update" && op["status"] == "idle")
                })
            {
                break;
            }
        }
    })
    .await
    .expect("normal turn settled");

    // Updating compactionPolicy while idle must NOT tear down the live handle.
    engine
        .handle_envelope(Envelope::new(
            "upd-pol",
            "session.update",
            now_rfc3339(),
            json!({
                "sessionId": "sess-slash-capture",
                "compactionPolicy": {
                    "postTurnAutoCompact": true,
                    "budgetTokens": 250000,
                    "forwardNativeEnv": true
                }
            }),
        ))
        .await;
    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get("sess-slash-capture").unwrap();
        assert!(
            sess.live.is_some(),
            "idle policy change must not kill live agent handle"
        );
        assert_eq!(sess.state.usage.effective_compact_limit, Some(250_000));
    }

    // Trigger manual /compact fallback and verify streamed text lands in Compaction.summary ONLY.
    engine
        .handle_envelope(Envelope::new(
            "cmp-1",
            "session.compact",
            now_rfc3339(),
            json!({ "sessionId": "sess-slash-capture" }),
        ))
        .await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while let Ok(ev) = rx.recv().await {
            if ev.message_type == "session.delta"
                && ev.payload["ops"].as_array().is_some_and(|ops| {
                    ops.iter().any(|op| {
                        op["op"] == "entry_update"
                            && op["entry"]["type"] == "compaction"
                            && op["entry"]["status"] == "completed"
                    })
                })
            {
                break;
            }
        }
    })
    .await
    .expect("compaction completed");

    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get("sess-slash-capture").unwrap();
        let assistant_count = sess
            .state
            .entries
            .iter()
            .filter(|e| matches!(e, TranscriptEntry::AssistantMessage { .. }))
            .count();
        let thought_count = sess
            .state
            .entries
            .iter()
            .filter(|e| matches!(e, TranscriptEntry::Thought { .. }))
            .count();
        assert_eq!(
            assistant_count, 1,
            "/compact fallback must not leak an orphan AssistantMessage"
        );
        assert_eq!(
            thought_count, 0,
            "/compact fallback must not leak an orphan Thought"
        );
        assert!(sess.state.usage.live_tps.is_none());
        assert_eq!(sess.last_auto_compacted_context_used, Some(180_000));
        assert!(matches!(
            sess.state.entries.last(),
            Some(TranscriptEntry::Compaction {
                status: crate::acp::CompactionStatus::Completed,
                summary: Some(s),
                ..
            }) if s == "Compacted: kept key decisions."
        ));
    }

    // Cold-session `session.compact` (after disconnect) must transition `Connecting -> Idle`
    // rather than wedging the session in `SessionStatus::Connecting`.
    engine
        .handle_envelope(Envelope::new(
            "disc-1",
            "session.disconnect",
            now_rfc3339(),
            json!({ "sessionId": "sess-slash-capture" }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "cmp-cold",
            "session.compact",
            now_rfc3339(),
            json!({ "sessionId": "sess-slash-capture" }),
        ))
        .await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while let Ok(ev) = rx.recv().await {
            if ev.message_type == "session.delta"
                && ev.payload["ops"].as_array().is_some_and(|ops| {
                    ops.iter()
                        .any(|op| op["op"] == "status_update" && op["status"] == "idle")
                })
            {
                break;
            }
        }
    })
    .await
    .expect("cold-session compaction settles Connecting -> Idle");
    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get("sess-slash-capture").unwrap();
        assert_eq!(sess.state.header.status, SessionStatus::Idle);
        assert!(!sess.compacting);
    }

    // Default-deny central compaction gate must block all non-whitelisted session mutations
    // (`config.set`, `update`, `switch_provider`, `mainline.reset`, `branch.fork`, `queue resume`,
    // duplicate `session.compact`) while allowing read-only subscribe & queue pause.
    {
        let mut map = engine.inner.sessions.lock().await;
        map.get_mut("sess-slash-capture").unwrap().compacting = true;
    }
    let blocked_cases: Vec<(&str, &str, Value, &str)> = vec![
        (
            "gate-cfg",
            "session.config.set",
            json!({ "sessionId": "sess-slash-capture", "configId": "model", "value": "m2" }),
            "session_busy",
        ),
        (
            "gate-upd",
            "session.update",
            json!({ "sessionId": "sess-slash-capture", "title": "Should Block" }),
            "session_busy",
        ),
        (
            "gate-sw",
            "session.switch_provider",
            json!({ "sessionId": "sess-slash-capture", "targetAgentId": "codex" }),
            "session_busy",
        ),
        (
            "gate-rst",
            "session.mainline.reset",
            json!({ "sessionId": "sess-slash-capture", "anchorEntryId": "e1" }),
            "session_busy",
        ),
        (
            "gate-bf",
            "session.branch.fork",
            json!({ "sessionId": "sess-slash-capture", "anchorEntryId": "e1", "agentProfileId": "agy" }),
            "session_busy",
        ),
        (
            "gate-qres",
            "prompt.queue.control",
            json!({ "sessionId": "sess-slash-capture", "action": "resume" }),
            "session_busy",
        ),
        (
            "gate-dup",
            "session.compact",
            json!({ "sessionId": "sess-slash-capture" }),
            "already_compacting",
        ),
    ];
    for (id, msg_type, payload, expected_code) in blocked_cases {
        engine
            .handle_envelope(Envelope::new(id, msg_type, now_rfc3339(), payload))
            .await;
        let err_ev = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let ev = rx.recv().await.unwrap();
                if ev.correlation_id.as_deref() == Some(id) {
                    return ev;
                }
            }
        })
        .await
        .expect("blocked command replied");
        assert_eq!(err_ev.message_type, "error", "{msg_type} must be rejected");
        assert_eq!(err_ev.payload["code"], json!(expected_code));
    }

    // Whitelisted read-only `session.subscribe` and non-resume `prompt.queue.control` pass cleanly.
    engine
        .handle_envelope(Envelope::new(
            "gate-qpause",
            "prompt.queue.control",
            now_rfc3339(),
            json!({ "sessionId": "sess-slash-capture", "action": "pause" }),
        ))
        .await;
    let ok_ev = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let ev = rx.recv().await.unwrap();
            if ev.correlation_id.as_deref() == Some("gate-qpause") {
                return ev;
            }
        }
    })
    .await
    .expect("whitelisted pause replied");
    assert_eq!(ok_ev.message_type, "ack");
    {
        let mut map = engine.inner.sessions.lock().await;
        map.get_mut("sess-slash-capture").unwrap().compacting = false;
    }
}

#[tokio::test]
async fn mid_turn_tool_boundary_auto_compact_cancels_at_boundary_and_silently_auto_continues() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let finish_tool = Arc::new(tokio::sync::Notify::new());
    let tool_started = Arc::new(tokio::sync::Notify::new());
    let cancel_before_tool_done = Arc::new(AtomicBool::new(false));
    let cancel_count = Arc::new(AtomicUsize::new(0));
    let prompt_count = Arc::new(AtomicUsize::new(0));

    struct BoundaryAutoCompactFactory {
        finish_tool: Arc<tokio::sync::Notify>,
        tool_started: Arc<tokio::sync::Notify>,
        cancel_before_tool_done: Arc<AtomicBool>,
        cancel_count: Arc<AtomicUsize>,
        prompt_count: Arc<AtomicUsize>,
    }

    impl AgentTransportFactory for BoundaryAutoCompactFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = crate::error::Result<ConnectedTransport>> + Send + 'a>>
        {
            let finish_tool = Arc::clone(&self.finish_tool);
            let tool_started = Arc::clone(&self.tool_started);
            let cancel_before_tool_done = Arc::clone(&self.cancel_before_tool_done);
            let cancel_count = Arc::clone(&self.cancel_count);
            let prompt_count = Arc::clone(&self.prompt_count);
            Box::pin(async move {
                let (client_read, agent_write) = tokio::io::duplex(64 * 1024);
                let (mut agent_read, client_write) = tokio::io::duplex(64 * 1024);
                let agent_write = Arc::new(tokio::sync::Mutex::new(agent_write));
                let tool_done = Arc::new(AtomicBool::new(false));
                let cancel_tx_slot: Arc<
                    tokio::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
                > = Arc::new(tokio::sync::Mutex::new(None));

                tokio::spawn(async move {
                    let mut lines = BufReader::new(&mut agent_read).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        let frame: JsonRpcFrame = serde_json::from_str(&line).expect("json-rpc");
                        let Some(method) = frame.method.as_deref() else {
                            continue;
                        };
                        let id = frame.id.clone().map(|v| json!(v)).unwrap_or(json!(0));
                        match method {
                            "initialize" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": {
                                            "loadSession": false,
                                            "sessionCapabilities": { "compact": {} }
                                        },
                                        "agentInfo": { "name": "mock-boundary-auto", "version": "1.0.0" }
                                    }
                                });
                                let mut w = agent_write.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/new" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": "acp-boundary-auto-1" }
                                });
                                let mut w = agent_write.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/cancel" => {
                                cancel_count.fetch_add(1, Ordering::SeqCst);
                                if !tool_done.load(Ordering::SeqCst) {
                                    cancel_before_tool_done.store(true, Ordering::SeqCst);
                                }
                                if let Some(tx) = cancel_tx_slot.lock().await.take() {
                                    let _ = tx.send(());
                                }
                            }
                            "session/compact" => {
                                for notif in [
                                    json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-boundary-auto-1",
                                            "update": {
                                                "sessionUpdate": "usage_update",
                                                "used": 42000,
                                                "size": 1000000
                                            }
                                        }
                                    }),
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": { "summary": "Summarized tool batch 1." }
                                    }),
                                ] {
                                    let mut w = agent_write.lock().await;
                                    let _ = w.write_all(format!("{notif}\n").as_bytes()).await;
                                }
                            }
                            "session/prompt" => {
                                let turn_no = prompt_count.fetch_add(1, Ordering::SeqCst) + 1;
                                if turn_no == 1 {
                                    let (tx, rx) = tokio::sync::oneshot::channel();
                                    *cancel_tx_slot.lock().await = Some(tx);
                                    let w = Arc::clone(&agent_write);
                                    let finish_tool = Arc::clone(&finish_tool);
                                    let tool_started = Arc::clone(&tool_started);
                                    let tool_done = Arc::clone(&tool_done);
                                    tokio::spawn(async move {
                                        for upd in [
                                            json!({
                                                "sessionUpdate": "tool_call",
                                                "toolCallId": "tc-build-1",
                                                "title": "Run build",
                                                "kind": "execute",
                                                "status": "in_progress"
                                            }),
                                            json!({
                                                "sessionUpdate": "usage_update",
                                                "used": 165000,
                                                "size": 1000000
                                            }),
                                        ] {
                                            let notif = json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/update",
                                                "params": {
                                                    "sessionId": "acp-boundary-auto-1",
                                                    "update": upd
                                                }
                                            });
                                            let mut guard = w.lock().await;
                                            let _ = guard
                                                .write_all(format!("{notif}\n").as_bytes())
                                                .await;
                                        }
                                        tool_started.notify_one();
                                        finish_tool.notified().await;
                                        tool_done.store(true, Ordering::SeqCst);
                                        let done_notif = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-boundary-auto-1",
                                                "update": {
                                                    "sessionUpdate": "tool_call_update",
                                                    "toolCallId": "tc-build-1",
                                                    "status": "completed"
                                                }
                                            }
                                        });
                                        {
                                            let mut guard = w.lock().await;
                                            let _ = guard
                                                .write_all(format!("{done_notif}\n").as_bytes())
                                                .await;
                                        }
                                        let _ = rx.await;
                                        let resp = json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": { "stopReason": "cancelled" }
                                        });
                                        let mut guard = w.lock().await;
                                        let _ =
                                            guard.write_all(format!("{resp}\n").as_bytes()).await;
                                    });
                                } else {
                                    // Auto-continue turn completes the remaining answer cleanly.
                                    for frame_out in [
                                        json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-boundary-auto-1",
                                                "update": {
                                                    "sessionUpdate": "agent_message_chunk",
                                                    "content": { "type": "text", "text": "Resumed cleanly after boundary compact." }
                                                }
                                            }
                                        }),
                                        json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": { "stopReason": "end_turn" }
                                        }),
                                    ] {
                                        let mut w = agent_write.lock().await;
                                        let _ =
                                            w.write_all(format!("{frame_out}\n").as_bytes()).await;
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

    let manifest = load_provider_manifest_str(
        include_str!("../../../../../spec/providers/codex.yaml"),
        "codex.yaml",
    )
    .expect("load codex manifest");
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-boundary-auto".into(),
            node_name: "Boundary Auto Node".into(),
            manifests: vec![manifest],
            coalesce_window_ms: 1,
            ..EngineConfig::default()
        },
        Arc::new(BoundaryAutoCompactFactory {
            finish_tool: Arc::clone(&finish_tool),
            tool_started: Arc::clone(&tool_started),
            cancel_before_tool_done: Arc::clone(&cancel_before_tool_done),
            cancel_count: Arc::clone(&cancel_count),
            prompt_count: Arc::clone(&prompt_count),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.inner.outbound_tx.subscribe();

    // Use `codex` (no Track 1 native auto-compact env var) so Track 2 mid-turn fires.
    engine
        .handle_envelope(Envelope::new(
            "create-bauto",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "sess-bauto",
                "workspacePath": "/tmp/acme/demo-app",
                "agentId": "codex",
                "compactionPolicy": {
                    "postTurnAutoCompact": true,
                    "budgetTokens": 150000
                }
            }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "prompt-bauto",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "sess-bauto",
                "prompt": "Run the multi-step build and finish cleanly."
            }),
        ))
        .await;

    tokio::time::timeout(Duration::from_secs(3), tool_started.notified())
        .await
        .expect("tool started");
    // Give the event pump time to process `usage_update` while tool is still active.
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        cancel_count.load(Ordering::SeqCst),
        0,
        "must not cancel while foreground tool is still in_progress"
    );

    // Release tool completion -> ToolBoundaryReached -> cancel -> compact -> silent auto-continue.
    finish_tool.notify_one();

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let _ = rx.recv().await;
            let map = engine.inner.sessions.lock().await;
            if let Some(sess) = map.get("sess-bauto") {
                let has_resumed = sess.state.entries.iter().any(|e| {
                    matches!(
                        e,
                        TranscriptEntry::AssistantMessage { text, .. }
                            if text.contains("Resumed cleanly after boundary compact.")
                    )
                });
                if has_resumed && sess.state.header.status == SessionStatus::Idle {
                    break;
                }
            }
        }
    })
    .await
    .expect("auto-continue completed after tool-boundary compaction");

    assert!(
        !cancel_before_tool_done.load(Ordering::SeqCst),
        "session/cancel must never fire before ToolBoundaryReached"
    );
    assert_eq!(cancel_count.load(Ordering::SeqCst), 1);
    assert_eq!(prompt_count.load(Ordering::SeqCst), 2);

    let map = engine.inner.sessions.lock().await;
    let sess = map.get("sess-bauto").unwrap();
    let user_prompts: Vec<_> = sess
        .state
        .entries
        .iter()
        .filter(|e| matches!(e, TranscriptEntry::UserPrompt { .. }))
        .collect();
    assert_eq!(
        user_prompts.len(),
        1,
        "silent auto-continue must not inject a synthetic UserPrompt entry"
    );
    assert!(sess.state.entries.iter().any(|e| matches!(
        e,
        TranscriptEntry::Compaction {
            status: crate::acp::CompactionStatus::Completed,
            trigger: crate::acp::CompactionTrigger::Auto,
            ..
        }
    )));
}

#[tokio::test]
async fn manual_mid_turn_compact_waits_for_tool_boundary_and_settles_idle_without_auto_continue() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let finish_tool = Arc::new(tokio::sync::Notify::new());
    let tool_started = Arc::new(tokio::sync::Notify::new());
    let cancel_count = Arc::new(AtomicUsize::new(0));
    let prompt_count = Arc::new(AtomicUsize::new(0));
    let captured_instructions = Arc::new(tokio::sync::Mutex::new(None::<String>));

    struct ManualBoundaryFactory {
        finish_tool: Arc<tokio::sync::Notify>,
        tool_started: Arc<tokio::sync::Notify>,
        cancel_count: Arc<AtomicUsize>,
        prompt_count: Arc<AtomicUsize>,
        captured_instructions: Arc<tokio::sync::Mutex<Option<String>>>,
    }

    impl AgentTransportFactory for ManualBoundaryFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = crate::error::Result<ConnectedTransport>> + Send + 'a>>
        {
            let finish_tool = Arc::clone(&self.finish_tool);
            let tool_started = Arc::clone(&self.tool_started);
            let cancel_count = Arc::clone(&self.cancel_count);
            let prompt_count = Arc::clone(&self.prompt_count);
            let captured_instructions = Arc::clone(&self.captured_instructions);
            Box::pin(async move {
                let (client_read, agent_write) = tokio::io::duplex(64 * 1024);
                let (mut agent_read, client_write) = tokio::io::duplex(64 * 1024);
                let agent_write = Arc::new(tokio::sync::Mutex::new(agent_write));
                let cancel_tx_slot: Arc<
                    tokio::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
                > = Arc::new(tokio::sync::Mutex::new(None));

                tokio::spawn(async move {
                    let mut lines = BufReader::new(&mut agent_read).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        let frame: JsonRpcFrame = serde_json::from_str(&line).expect("json-rpc");
                        let Some(method) = frame.method.as_deref() else {
                            continue;
                        };
                        let id = frame.id.clone().map(|v| json!(v)).unwrap_or(json!(0));
                        match method {
                            "initialize" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": {
                                            "loadSession": false,
                                            "sessionCapabilities": { "compact": {} }
                                        },
                                        "agentInfo": { "name": "mock-manual-boundary", "version": "1.0.0" }
                                    }
                                });
                                let mut w = agent_write.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/new" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": "acp-manual-boundary-1" }
                                });
                                let mut w = agent_write.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/cancel" => {
                                cancel_count.fetch_add(1, Ordering::SeqCst);
                                if let Some(tx) = cancel_tx_slot.lock().await.take() {
                                    let _ = tx.send(());
                                }
                            }
                            "session/compact" => {
                                *captured_instructions.lock().await = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p.get("instructions"))
                                    .and_then(|v| v.as_str())
                                    .map(str::to_string);
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "summary": "Manual mid-turn compact done." }
                                });
                                let mut w = agent_write.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/prompt" => {
                                prompt_count.fetch_add(1, Ordering::SeqCst);
                                let (tx, rx) = tokio::sync::oneshot::channel();
                                *cancel_tx_slot.lock().await = Some(tx);
                                let w = Arc::clone(&agent_write);
                                let finish_tool = Arc::clone(&finish_tool);
                                let tool_started = Arc::clone(&tool_started);
                                tokio::spawn(async move {
                                    let notif = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-manual-boundary-1",
                                            "update": {
                                                "sessionUpdate": "tool_call",
                                                "toolCallId": "tc-write-1",
                                                "title": "Edit file",
                                                "kind": "edit",
                                                "status": "in_progress"
                                            }
                                        }
                                    });
                                    {
                                        let mut guard = w.lock().await;
                                        let _ =
                                            guard.write_all(format!("{notif}\n").as_bytes()).await;
                                    }
                                    tool_started.notify_one();
                                    finish_tool.notified().await;
                                    let done_notif = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-manual-boundary-1",
                                            "update": {
                                                "sessionUpdate": "tool_call_update",
                                                "toolCallId": "tc-write-1",
                                                "status": "completed"
                                            }
                                        }
                                    });
                                    {
                                        let mut guard = w.lock().await;
                                        let _ = guard
                                            .write_all(format!("{done_notif}\n").as_bytes())
                                            .await;
                                    }
                                    let _ = rx.await;
                                    let resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": { "stopReason": "cancelled" }
                                    });
                                    let mut guard = w.lock().await;
                                    let _ = guard.write_all(format!("{resp}\n").as_bytes()).await;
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

    let manifest = load_provider_manifest_str(
        include_str!("../../../../../spec/providers/antigravity.yaml"),
        "antigravity.yaml",
    )
    .expect("load agy manifest");
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-manual-boundary".into(),
            node_name: "Manual Boundary Node".into(),
            manifests: vec![manifest],
            coalesce_window_ms: 1,
            ..EngineConfig::default()
        },
        Arc::new(ManualBoundaryFactory {
            finish_tool: Arc::clone(&finish_tool),
            tool_started: Arc::clone(&tool_started),
            cancel_count: Arc::clone(&cancel_count),
            prompt_count: Arc::clone(&prompt_count),
            captured_instructions: Arc::clone(&captured_instructions),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.inner.outbound_tx.subscribe();

    engine
        .handle_envelope(Envelope::new(
            "create-mb",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "sess-mb",
                "workspacePath": "/tmp/acme/demo-app",
                "agentId": "agy"
            }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "prompt-mb",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "sess-mb",
                "prompt": "Apply refactor"
            }),
        ))
        .await;

    tokio::time::timeout(Duration::from_secs(3), tool_started.notified())
        .await
        .expect("tool started");
    // Give event pump time to register active foreground tool.
    tokio::time::sleep(Duration::from_millis(50)).await;

    engine
        .handle_envelope(Envelope::new(
            "compact-mb",
            "session.compact",
            now_rfc3339(),
            json!({
                "sessionId": "sess-mb",
                "instructions": "keep test status"
            }),
        ))
        .await;
    let ack = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let ev = rx.recv().await.unwrap();
            if ev.correlation_id.as_deref() == Some("compact-mb") {
                return ev;
            }
        }
    })
    .await
    .expect("compact ack");
    assert_eq!(ack.message_type, "ack");
    assert_eq!(ack.payload["detail"], json!("compaction_scheduled"));
    assert_eq!(
        cancel_count.load(Ordering::SeqCst),
        0,
        "manual compact must wait for active tool boundary"
    );

    // Finish active tool -> ToolBoundaryReached -> cancel -> manual compact -> Idle (no auto-continue).
    let finished = Arc::new(AtomicBool::new(false));
    finish_tool.notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let _ = rx.recv().await;
            let map = engine.inner.sessions.lock().await;
            if let Some(sess) = map.get("sess-mb") {
                let done = sess.state.entries.iter().any(|e| {
                    matches!(
                        e,
                        TranscriptEntry::Compaction {
                            status: crate::acp::CompactionStatus::Completed,
                            trigger: crate::acp::CompactionTrigger::Manual,
                            ..
                        }
                    )
                });
                if done && !sess.compacting && sess.state.header.status == SessionStatus::Idle {
                    finished.store(true, Ordering::SeqCst);
                    break;
                }
            }
        }
    })
    .await
    .expect("manual mid-turn compact settled");

    assert!(finished.load(Ordering::SeqCst));
    assert_eq!(cancel_count.load(Ordering::SeqCst), 1);
    assert_eq!(
        prompt_count.load(Ordering::SeqCst),
        1,
        "manual mid-turn compact must settle Idle without auto-continuing"
    );
    assert_eq!(
        captured_instructions.lock().await.as_deref(),
        Some("keep test status")
    );
}

#[tokio::test]
async fn cancel_rewind_provider_defers_track2_auto_compact_to_end_turn() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let cancel_count = Arc::new(AtomicUsize::new(0));
    let compact_count = Arc::new(AtomicUsize::new(0));

    struct CancelRewindFactory {
        cancel_count: Arc<AtomicUsize>,
        compact_count: Arc<AtomicUsize>,
    }

    impl AgentTransportFactory for CancelRewindFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = crate::error::Result<ConnectedTransport>> + Send + 'a>>
        {
            let cancel_count = Arc::clone(&self.cancel_count);
            let compact_count = Arc::clone(&self.compact_count);
            Box::pin(async move {
                let (client_read, mut agent_write) = tokio::io::duplex(64 * 1024);
                let (mut agent_read, client_write) = tokio::io::duplex(64 * 1024);

                tokio::spawn(async move {
                    let mut lines = BufReader::new(&mut agent_read).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        let frame: JsonRpcFrame = serde_json::from_str(&line).expect("json-rpc");
                        let Some(method) = frame.method.as_deref() else {
                            continue;
                        };
                        let id = frame.id.clone().map(|v| json!(v)).unwrap_or(json!(0));
                        match method {
                            "initialize" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": {
                                            "loadSession": false,
                                            "sessionCapabilities": { "compact": {} }
                                        },
                                        "agentInfo": { "name": "mock-grok-rewind", "version": "1.0.0" },
                                        "_meta": { "cancelRewind": true }
                                    }
                                });
                                let _ = agent_write.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/new" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": "acp-rewind-1" }
                                });
                                let _ = agent_write.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/cancel" => {
                                cancel_count.fetch_add(1, Ordering::SeqCst);
                            }
                            "session/compact" => {
                                compact_count.fetch_add(1, Ordering::SeqCst);
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "summary": "Post-turn safe compact." }
                                });
                                let _ = agent_write.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/prompt" => {
                                let usage = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "acp-rewind-1",
                                        "update": {
                                            "sessionUpdate": "usage_update",
                                            "used": 180000,
                                            "size": 1000000
                                        }
                                    }
                                });
                                let _ =
                                    agent_write.write_all(format!("{usage}\n").as_bytes()).await;
                                tokio::time::sleep(Duration::from_millis(60)).await;
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "stopReason": "end_turn" }
                                });
                                let _ = agent_write.write_all(format!("{resp}\n").as_bytes()).await;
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
        include_str!("../../../../../spec/providers/grok.yaml"),
        "grok.yaml",
    )
    .expect("load grok manifest");
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-rewind".into(),
            node_name: "Rewind Guard Node".into(),
            manifests: vec![manifest],
            coalesce_window_ms: 1,
            ..EngineConfig::default()
        },
        Arc::new(CancelRewindFactory {
            cancel_count: Arc::clone(&cancel_count),
            compact_count: Arc::clone(&compact_count),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.inner.outbound_tx.subscribe();

    engine
        .handle_envelope(Envelope::new(
            "create-rw",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "sess-rw",
                "workspacePath": "/tmp/acme/demo-app",
                "agentId": "grok",
                "compactionPolicy": {
                    "postTurnAutoCompact": true,
                    "budgetTokens": 150000
                }
            }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "prompt-rw",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "sess-rw",
                "prompt": "Work cleanly"
            }),
        ))
        .await;

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let _ = rx.recv().await;
            let map = engine.inner.sessions.lock().await;
            if let Some(sess) = map.get("sess-rw") {
                if compact_count.load(Ordering::SeqCst) == 1
                    && !sess.compacting
                    && sess.state.header.status == SessionStatus::Idle
                {
                    break;
                }
            }
        }
    })
    .await
    .expect("post-turn fallback compact completed");

    assert_eq!(
        cancel_count.load(Ordering::SeqCst),
        0,
        "cancelRewind provider must not receive mid-turn auto-compact cancel"
    );
    assert_eq!(compact_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn detached_background_wakeup_mid_turn_auto_compact_runs_and_auto_continues() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    let timer_fire = Arc::new(Notify::new());
    let cancel_count = Arc::new(AtomicUsize::new(0));
    let compact_count = Arc::new(AtomicUsize::new(0));
    let prompts_seen = Arc::new(Mutex::new(Vec::<String>::new()));

    struct DetachedCompactFactory {
        timer_fire: Arc<Notify>,
        cancel_count: Arc<AtomicUsize>,
        compact_count: Arc<AtomicUsize>,
        prompts_seen: Arc<Mutex<Vec<String>>>,
    }

    impl AgentTransportFactory for DetachedCompactFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = crate::error::Result<ConnectedTransport>> + Send + 'a>>
        {
            let timer_fire = Arc::clone(&self.timer_fire);
            let cancel_count = Arc::clone(&self.cancel_count);
            let compact_count = Arc::clone(&self.compact_count);
            let prompts_seen = Arc::clone(&self.prompts_seen);
            Box::pin(async move {
                let (client_read, agent_write) = tokio::io::duplex(64 * 1024);
                let (mut agent_read, client_write) = tokio::io::duplex(64 * 1024);
                let agent_write = Arc::new(tokio::sync::Mutex::new(agent_write));
                let cancel_tx_slot: Arc<
                    tokio::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
                > = Arc::new(tokio::sync::Mutex::new(None));

                tokio::spawn(async move {
                    let mut lines = BufReader::new(&mut agent_read).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        let frame: JsonRpcFrame = serde_json::from_str(&line).expect("json-rpc");
                        let Some(method) = frame.method.as_deref() else {
                            continue;
                        };
                        let id = frame.id.clone().map(|v| json!(v)).unwrap_or(json!(0));
                        match method {
                            "initialize" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": {
                                            "loadSession": false,
                                            "sessionCapabilities": { "compact": {} }
                                        },
                                        "agentInfo": { "name": "mock-detached-compact", "version": "1.0.0" }
                                    }
                                });
                                let mut w = agent_write.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/new" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": "acp-detached-compact-1" }
                                });
                                let mut w = agent_write.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/cancel" => {
                                cancel_count.fetch_add(1, Ordering::SeqCst);
                                if let Some(tx) = cancel_tx_slot.lock().await.take() {
                                    let _ = tx.send(());
                                }
                            }
                            "session/compact" => {
                                compact_count.fetch_add(1, Ordering::SeqCst);
                                for frame_out in [
                                    json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-detached-compact-1",
                                            "update": {
                                                "sessionUpdate": "usage_update",
                                                "used": 38000,
                                                "size": 1000000
                                            }
                                        }
                                    }),
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": { "summary": "Compacted detached wakeup context." }
                                    }),
                                ] {
                                    let mut w = agent_write.lock().await;
                                    let _ = w.write_all(format!("{frame_out}\n").as_bytes()).await;
                                }
                            }
                            "session/prompt" => {
                                let text = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p["prompt"][0]["text"].as_str())
                                    .unwrap_or("")
                                    .to_string();
                                let turn_no = {
                                    let mut seen = prompts_seen.lock().await;
                                    seen.push(text);
                                    seen.len()
                                };
                                if turn_no == 1 {
                                    let (tx, rx) = tokio::sync::oneshot::channel();
                                    *cancel_tx_slot.lock().await = Some(tx);
                                    let w = Arc::clone(&agent_write);
                                    let fire = Arc::clone(&timer_fire);
                                    tokio::spawn(async move {
                                        for upd in [
                                            json!({
                                                "sessionUpdate": "tool_call",
                                                "toolCallId": "sched_bg_1",
                                                "title": "Run schedule",
                                                "kind": "other",
                                                "status": "in_progress",
                                                "rawInput": { "DurationSeconds": 60, "Prompt": "resume task" }
                                            }),
                                            json!({
                                                "sessionUpdate": "agent_message_chunk",
                                                "content": { "type": "text", "text": "Scheduled background check." }
                                            }),
                                            json!({
                                                "sessionUpdate": "usage_update",
                                                "used": 25000,
                                                "size": 1000000,
                                                "_meta": { "antigravity": { "turnUsage": { "inputTokens": 20000, "outputTokens": 500 } } }
                                            }),
                                        ] {
                                            let notif = json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/update",
                                                "params": {
                                                    "sessionId": "acp-detached-compact-1",
                                                    "update": upd
                                                }
                                            });
                                            let mut guard = w.lock().await;
                                            let _ = guard
                                                .write_all(format!("{notif}\n").as_bytes())
                                                .await;
                                        }
                                        // Hold open until background wakeup fires.
                                        fire.notified().await;
                                        for upd in [
                                            json!({
                                                "sessionUpdate": "tool_call_update",
                                                "toolCallId": "sched_bg_1",
                                                "status": "completed"
                                            }),
                                            json!({
                                                "sessionUpdate": "agent_message_chunk",
                                                "content": { "type": "text", "text": "Wakeup streaming heavy output..." }
                                            }),
                                            json!({
                                                "sessionUpdate": "usage_update",
                                                "used": 165000,
                                                "size": 1000000
                                            }),
                                        ] {
                                            let notif = json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/update",
                                                "params": {
                                                    "sessionId": "acp-detached-compact-1",
                                                    "update": upd
                                                }
                                            });
                                            let mut guard = w.lock().await;
                                            let _ = guard
                                                .write_all(format!("{notif}\n").as_bytes())
                                                .await;
                                        }
                                        // Wait for mid-turn auto-compact cancel, then settle Cancelled.
                                        let _ = rx.await;
                                        let resp = json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": { "stopReason": "cancelled" }
                                        });
                                        let mut guard = w.lock().await;
                                        let _ =
                                            guard.write_all(format!("{resp}\n").as_bytes()).await;
                                    });
                                } else {
                                    for frame_out in [
                                        json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-detached-compact-1",
                                                "update": {
                                                    "sessionUpdate": "agent_message_chunk",
                                                    "content": { "type": "text", "text": "Auto-continued cleanly after detached compact." }
                                                }
                                            }
                                        }),
                                        json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": { "stopReason": "end_turn" }
                                        }),
                                    ] {
                                        let mut w = agent_write.lock().await;
                                        let _ =
                                            w.write_all(format!("{frame_out}\n").as_bytes()).await;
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

    let manifest = load_provider_manifest_str(
        include_str!("../../../../../spec/providers/codex.yaml"),
        "codex.yaml",
    )
    .expect("load codex manifest");
    let mut runtime = RuntimeConfig::default();
    runtime.timeouts.background_yield_debounce = Duration::from_millis(20);
    runtime.timeouts.mid_turn_auto_compact_grace = Duration::from_millis(20);

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-detached-compact".into(),
            node_name: "Detached Compact Node".into(),
            manifests: vec![manifest],
            coalesce_window_ms: 0,
            runtime,
            ..EngineConfig::default()
        },
        Arc::new(DetachedCompactFactory {
            timer_fire: Arc::clone(&timer_fire),
            cancel_count: Arc::clone(&cancel_count),
            compact_count: Arc::clone(&compact_count),
            prompts_seen: Arc::clone(&prompts_seen),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.inner.outbound_tx.subscribe();

    engine
        .handle_envelope(Envelope::new(
            "create-dc",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "sess-dc",
                "workspacePath": "/tmp/acme/demo-app",
                "agentId": "codex",
                "compactionPolicy": {
                    "postTurnAutoCompact": true,
                    "budgetTokens": 150000
                }
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.correlation_id.as_deref() == Some("create-dc")
    })
    .await;

    engine
        .handle_envelope(Envelope::new(
            "prompt-dc",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "sess-dc",
                "prompt": "Start background watch and finish."
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.correlation_id.as_deref() == Some("prompt-dc")
    })
    .await;

    // 1. Wait deterministically for Turn 1 to yield foreground to Idle while detached waiter holds RPC.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            {
                let map = engine.inner.sessions.lock().await;
                if map.get("sess-dc").is_some_and(|s| {
                    s.state.header.status == SessionStatus::Idle
                        && s.detached_bg_wait_gen.is_some()
                        && s.semantic.active_background_count() == 1
                }) {
                    break;
                }
            }
            let _ = rx.recv().await;
        }
    })
    .await
    .expect("turn 1 yielded to background");

    // 2. Wake up background timer -> crosses budget -> cancels detached RPC -> compacts -> auto-continues.
    timer_fire.notify_one();

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            {
                let map = engine.inner.sessions.lock().await;
                if let Some(sess) = map.get("sess-dc") {
                    let has_continued = sess.state.entries.iter().any(|e| {
                        matches!(
                            e,
                            TranscriptEntry::AssistantMessage { text, is_streaming, .. }
                                if text.contains("Auto-continued cleanly after detached compact.")
                                    && !is_streaming
                        )
                    });
                    if has_continued
                        && sess.state.header.status == SessionStatus::Idle
                        && !sess.compacting
                    {
                        break;
                    }
                }
            }
            let _ = rx.recv().await;
        }
    })
    .await
    .expect("detached wakeup compaction + auto-continue settled cleanly");

    assert_eq!(cancel_count.load(Ordering::SeqCst), 1);
    assert_eq!(compact_count.load(Ordering::SeqCst), 1);
    let seen = prompts_seen.lock().await;
    assert_eq!(seen.len(), 2);
    assert!(seen[1].contains("automatically compacted at a tool boundary"));
    drop(seen);

    let map = engine.inner.sessions.lock().await;
    let sess = map.get("sess-dc").unwrap();
    assert_eq!(sess.state.header.status, SessionStatus::Idle);
    assert!(
        sess.pending_compaction.is_none(),
        "pending_compaction must not leak after detached wakeup settlement"
    );
    assert!(sess.detached_bg_wait_gen.is_none());
    let user_prompts: Vec<_> = sess
        .state
        .entries
        .iter()
        .filter(|e| matches!(e, TranscriptEntry::UserPrompt { .. }))
        .collect();
    assert_eq!(
        user_prompts.len(),
        1,
        "silent auto-continue must not inject a synthetic UserPrompt entry"
    );
    assert!(sess.state.entries.iter().any(|e| matches!(
        e,
        TranscriptEntry::Compaction {
            status: crate::acp::CompactionStatus::Completed,
            trigger: crate::acp::CompactionTrigger::Auto,
            ..
        }
    )));
}

#[tokio::test]
async fn detached_background_wakeup_advances_sync_watermark_without_bogus_handoff() {
    use tokio::sync::Notify;

    let timer_fire = Arc::new(Notify::new());
    let prompts_seen = Arc::new(Mutex::new(Vec::<Vec<String>>::new()));

    struct DetachedWatermarkFactory {
        timer_fire: Arc<Notify>,
        prompts_seen: Arc<Mutex<Vec<Vec<String>>>>,
    }

    impl AgentTransportFactory for DetachedWatermarkFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = crate::error::Result<ConnectedTransport>> + Send + 'a>>
        {
            let timer_fire = Arc::clone(&self.timer_fire);
            let prompts_seen = Arc::clone(&self.prompts_seen);
            Box::pin(async move {
                let (client_read, agent_write) = tokio::io::duplex(64 * 1024);
                let (mut agent_read, client_write) = tokio::io::duplex(64 * 1024);
                let agent_write = Arc::new(tokio::sync::Mutex::new(agent_write));

                tokio::spawn(async move {
                    let mut lines = BufReader::new(&mut agent_read).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        let frame: JsonRpcFrame = serde_json::from_str(&line).expect("json-rpc");
                        let Some(method) = frame.method.as_deref() else {
                            continue;
                        };
                        let id = frame.id.clone().map(|v| json!(v)).unwrap_or(json!(0));
                        match method {
                            "initialize" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": { "loadSession": false },
                                        "agentInfo": { "name": "mock-watermark", "version": "1.0.0" }
                                    }
                                });
                                let mut w = agent_write.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/new" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": "acp-watermark-1" }
                                });
                                let mut w = agent_write.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/prompt" => {
                                let block_texts: Vec<String> = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p["prompt"].as_array())
                                    .map(|arr| {
                                        arr.iter()
                                            .filter_map(|b| b["text"].as_str().map(str::to_string))
                                            .collect()
                                    })
                                    .unwrap_or_default();
                                let turn_no = {
                                    let mut seen = prompts_seen.lock().await;
                                    seen.push(block_texts);
                                    seen.len()
                                };
                                if turn_no == 1 {
                                    let w = Arc::clone(&agent_write);
                                    let fire = Arc::clone(&timer_fire);
                                    tokio::spawn(async move {
                                        for upd in [
                                            json!({
                                                "sessionUpdate": "tool_call",
                                                "toolCallId": "sched_wm_1",
                                                "title": "Run schedule",
                                                "kind": "other",
                                                "status": "in_progress",
                                                "rawInput": { "DurationSeconds": 30, "Prompt": "ping" }
                                            }),
                                            json!({
                                                "sessionUpdate": "agent_message_chunk",
                                                "content": { "type": "text", "text": "Timer scheduled." }
                                            }),
                                            json!({
                                                "sessionUpdate": "usage_update",
                                                "used": 1000,
                                                "size": 100000,
                                                "_meta": { "antigravity": { "turnUsage": { "inputTokens": 900, "outputTokens": 100 } } }
                                            }),
                                        ] {
                                            let notif = json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/update",
                                                "params": {
                                                    "sessionId": "acp-watermark-1",
                                                    "update": upd
                                                }
                                            });
                                            let mut guard = w.lock().await;
                                            let _ = guard
                                                .write_all(format!("{notif}\n").as_bytes())
                                                .await;
                                        }
                                        fire.notified().await;
                                        for frame_out in [
                                            json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/update",
                                                "params": {
                                                    "sessionId": "acp-watermark-1",
                                                    "update": {
                                                        "sessionUpdate": "tool_call_update",
                                                        "toolCallId": "sched_wm_1",
                                                        "status": "completed"
                                                    }
                                                }
                                            }),
                                            json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/update",
                                                "params": {
                                                    "sessionId": "acp-watermark-1",
                                                    "update": {
                                                        "sessionUpdate": "agent_message_chunk",
                                                        "content": { "type": "text", "text": "Background timer fired!" }
                                                    }
                                                }
                                            }),
                                            json!({
                                                "jsonrpc": "2.0",
                                                "id": id,
                                                "result": { "stopReason": "end_turn" }
                                            }),
                                        ] {
                                            let mut guard = w.lock().await;
                                            let _ = guard
                                                .write_all(format!("{frame_out}\n").as_bytes())
                                                .await;
                                        }
                                    });
                                } else {
                                    for frame_out in [
                                        json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-watermark-1",
                                                "update": {
                                                    "sessionUpdate": "agent_message_chunk",
                                                    "content": { "type": "text", "text": "Follow-up received cleanly." }
                                                }
                                            }
                                        }),
                                        json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": { "stopReason": "end_turn" }
                                        }),
                                    ] {
                                        let mut w = agent_write.lock().await;
                                        let _ =
                                            w.write_all(format!("{frame_out}\n").as_bytes()).await;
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
    runtime.timeouts.background_yield_debounce = Duration::from_millis(20);

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-wm".into(),
            node_name: "Watermark Node".into(),
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 0,
            runtime,
            ..EngineConfig::default()
        },
        Arc::new(DetachedWatermarkFactory {
            timer_fire: Arc::clone(&timer_fire),
            prompts_seen: Arc::clone(&prompts_seen),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.inner.outbound_tx.subscribe();

    engine
        .handle_envelope(Envelope::new(
            "create-wm",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "sess-wm",
                "workspacePath": "/tmp/acme/demo-app",
                "agentId": "agy"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.correlation_id.as_deref() == Some("create-wm")
    })
    .await;

    engine
        .handle_envelope(Envelope::new(
            "p1-wm",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "sess-wm",
                "prompt": "Schedule reminder"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("p1-wm")).await;

    // 1. Wait for foreground soft-yield.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            {
                let map = engine.inner.sessions.lock().await;
                if map.get("sess-wm").is_some_and(|s| {
                    s.state.header.status == SessionStatus::Idle && s.detached_bg_wait_gen.is_some()
                }) {
                    break;
                }
            }
            let _ = rx.recv().await;
        }
    })
    .await
    .expect("turn 1 yielded");

    // 2. Fire background timer and wait for detached waiter settlement.
    timer_fire.notify_one();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            {
                let map = engine.inner.sessions.lock().await;
                if map.get("sess-wm").is_some_and(|s| {
                    s.state.header.status == SessionStatus::Idle
                        && s.detached_bg_wait_gen.is_none()
                        && s.state.entries.iter().any(|e| {
                            matches!(
                                e,
                                TranscriptEntry::AssistantMessage { text, is_streaming, .. }
                                    if text.contains("Background timer fired!") && !is_streaming
                            )
                        })
                }) {
                    break;
                }
            }
            let _ = rx.recv().await;
        }
    })
    .await
    .expect("detached wakeup settled");

    // Verify watermark advanced past the background wakeup assistant entry.
    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get("sess-wm").unwrap();
        let last_mainline_id = sess
            .state
            .entries
            .iter()
            .rev()
            .find(|e| {
                !crate::reducer::entry_is_detached(e)
                    && crate::reducer::entry_branch_id(e).is_none()
            })
            .map(|e| crate::reducer::entry_id_of(e).to_string());
        assert_eq!(sess.live_synced_up_to_entry_id, last_mainline_id);
        assert_eq!(
            sess.provider_affinities
                .get("agy")
                .and_then(|a| a.synced_up_to_entry_id.clone()),
            last_mainline_id
        );
    }

    // 3. Send a normal follow-up prompt on the SAME live provider.
    engine
        .handle_envelope(Envelope::new(
            "p2-wm",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "sess-wm",
                "prompt": "Thanks, what is next?"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("p2-wm")).await;

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            {
                let map = engine.inner.sessions.lock().await;
                if map.get("sess-wm").is_some_and(|s| {
                    s.state.header.status == SessionStatus::Idle
                        && s.state.entries.iter().any(|e| {
                            matches!(
                                e,
                                TranscriptEntry::AssistantMessage { text, is_streaming, .. }
                                    if text.contains("Follow-up received cleanly.")
                                        && !is_streaming
                            )
                        })
                }) {
                    break;
                }
            }
            let _ = rx.recv().await;
        }
    })
    .await
    .expect("follow-up prompt completed");

    let seen = prompts_seen.lock().await;
    assert_eq!(seen.len(), 2);
    let followup_joined = seen[1].join("\n");
    assert!(
        !followup_joined.contains("<polyglot_handoff_context>"),
        "same-provider follow-up must not inject bogus handoff tag, got: {followup_joined}"
    );
    assert!(
        !followup_joined.contains("Updates Since Your Last Turn"),
        "same-provider follow-up must not inject bogus delta handoff preamble, got: {followup_joined}"
    );
    assert_eq!(followup_joined, "Thanks, what is next?");
}

#[tokio::test]
async fn usage_update_immediately_before_tool_call_defers_cancel_until_tool_boundary() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::sync::Notify;

    let tool_started = Arc::new(Notify::new());
    let finish_tool = Arc::new(Notify::new());
    let cancel_before_tool_done = Arc::new(AtomicBool::new(false));
    let cancel_count = Arc::new(AtomicUsize::new(0));
    let compact_count = Arc::new(AtomicUsize::new(0));
    let prompt_count = Arc::new(AtomicUsize::new(0));

    struct UsageBeforeToolFactory {
        tool_started: Arc<Notify>,
        finish_tool: Arc<Notify>,
        cancel_before_tool_done: Arc<AtomicBool>,
        cancel_count: Arc<AtomicUsize>,
        compact_count: Arc<AtomicUsize>,
        prompt_count: Arc<AtomicUsize>,
    }

    impl AgentTransportFactory for UsageBeforeToolFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = crate::error::Result<ConnectedTransport>> + Send + 'a>>
        {
            let tool_started = Arc::clone(&self.tool_started);
            let finish_tool = Arc::clone(&self.finish_tool);
            let cancel_before_tool_done = Arc::clone(&self.cancel_before_tool_done);
            let cancel_count = Arc::clone(&self.cancel_count);
            let compact_count = Arc::clone(&self.compact_count);
            let prompt_count = Arc::clone(&self.prompt_count);
            Box::pin(async move {
                let (client_read, agent_write) = tokio::io::duplex(64 * 1024);
                let (mut agent_read, client_write) = tokio::io::duplex(64 * 1024);
                let agent_write = Arc::new(tokio::sync::Mutex::new(agent_write));
                let tool_done = Arc::new(AtomicBool::new(false));
                let cancel_tx_slot: Arc<
                    tokio::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
                > = Arc::new(tokio::sync::Mutex::new(None));

                tokio::spawn(async move {
                    let mut lines = BufReader::new(&mut agent_read).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        let frame: JsonRpcFrame = serde_json::from_str(&line).expect("json-rpc");
                        let Some(method) = frame.method.as_deref() else {
                            continue;
                        };
                        let id = frame.id.clone().map(|v| json!(v)).unwrap_or(json!(0));
                        match method {
                            "initialize" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": {
                                            "loadSession": false,
                                            "sessionCapabilities": { "compact": {} }
                                        },
                                        "agentInfo": { "name": "mock-usage-race", "version": "1.0.0" }
                                    }
                                });
                                let mut w = agent_write.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/new" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": "acp-usage-race-1" }
                                });
                                let mut w = agent_write.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/cancel" => {
                                cancel_count.fetch_add(1, Ordering::SeqCst);
                                if !tool_done.load(Ordering::SeqCst) {
                                    cancel_before_tool_done.store(true, Ordering::SeqCst);
                                }
                                if let Some(tx) = cancel_tx_slot.lock().await.take() {
                                    let _ = tx.send(());
                                }
                            }
                            "session/compact" => {
                                compact_count.fetch_add(1, Ordering::SeqCst);
                                for frame_out in [
                                    json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-usage-race-1",
                                            "update": {
                                                "sessionUpdate": "usage_update",
                                                "used": 40000,
                                                "size": 1000000
                                            }
                                        }
                                    }),
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": { "summary": "Compacted after deferred tool boundary." }
                                    }),
                                ] {
                                    let mut w = agent_write.lock().await;
                                    let _ = w.write_all(format!("{frame_out}\n").as_bytes()).await;
                                }
                            }
                            "session/prompt" => {
                                let turn_no = prompt_count.fetch_add(1, Ordering::SeqCst) + 1;
                                if turn_no == 1 {
                                    let (tx, rx) = tokio::sync::oneshot::channel();
                                    *cancel_tx_slot.lock().await = Some(tx);
                                    let w = Arc::clone(&agent_write);
                                    let tool_started = Arc::clone(&tool_started);
                                    let finish_tool = Arc::clone(&finish_tool);
                                    let tool_done = Arc::clone(&tool_done);
                                    tokio::spawn(async move {
                                        // Emit `usage_update` BEFORE `tool_call` (exact `agy` ordering).
                                        for upd in [
                                            json!({
                                                "sessionUpdate": "usage_update",
                                                "used": 165000,
                                                "size": 1000000
                                            }),
                                            json!({
                                                "sessionUpdate": "tool_call",
                                                "toolCallId": "tc-after-usage",
                                                "title": "Run cargo test",
                                                "kind": "execute",
                                                "status": "in_progress"
                                            }),
                                        ] {
                                            let notif = json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/update",
                                                "params": {
                                                    "sessionId": "acp-usage-race-1",
                                                    "update": upd
                                                }
                                            });
                                            let mut guard = w.lock().await;
                                            let _ = guard
                                                .write_all(format!("{notif}\n").as_bytes())
                                                .await;
                                        }
                                        tool_started.notify_one();
                                        finish_tool.notified().await;
                                        tool_done.store(true, Ordering::SeqCst);
                                        let done_notif = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-usage-race-1",
                                                "update": {
                                                    "sessionUpdate": "tool_call_update",
                                                    "toolCallId": "tc-after-usage",
                                                    "status": "completed"
                                                }
                                            }
                                        });
                                        {
                                            let mut guard = w.lock().await;
                                            let _ = guard
                                                .write_all(format!("{done_notif}\n").as_bytes())
                                                .await;
                                        }
                                        let _ = rx.await;
                                        let resp = json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": { "stopReason": "cancelled" }
                                        });
                                        let mut guard = w.lock().await;
                                        let _ =
                                            guard.write_all(format!("{resp}\n").as_bytes()).await;
                                    });
                                } else {
                                    for frame_out in [
                                        json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-usage-race-1",
                                                "update": {
                                                    "sessionUpdate": "agent_message_chunk",
                                                    "content": { "type": "text", "text": "Resumed after deferred tool completed." }
                                                }
                                            }
                                        }),
                                        json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": { "stopReason": "end_turn" }
                                        }),
                                    ] {
                                        let mut w = agent_write.lock().await;
                                        let _ =
                                            w.write_all(format!("{frame_out}\n").as_bytes()).await;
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

    let manifest = load_provider_manifest_str(
        include_str!("../../../../../spec/providers/codex.yaml"),
        "codex.yaml",
    )
    .expect("load codex manifest");
    let mut runtime = RuntimeConfig::default();
    runtime.timeouts.mid_turn_auto_compact_grace = Duration::from_millis(80);

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-usage-race".into(),
            node_name: "Usage Race Node".into(),
            manifests: vec![manifest],
            coalesce_window_ms: 0,
            runtime,
            ..EngineConfig::default()
        },
        Arc::new(UsageBeforeToolFactory {
            tool_started: Arc::clone(&tool_started),
            finish_tool: Arc::clone(&finish_tool),
            cancel_before_tool_done: Arc::clone(&cancel_before_tool_done),
            cancel_count: Arc::clone(&cancel_count),
            compact_count: Arc::clone(&compact_count),
            prompt_count: Arc::clone(&prompt_count),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.inner.outbound_tx.subscribe();

    engine
        .handle_envelope(Envelope::new(
            "create-ur",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "sess-ur",
                "workspacePath": "/tmp/acme/demo-app",
                "agentId": "codex",
                "compactionPolicy": {
                    "postTurnAutoCompact": true,
                    "budgetTokens": 150000
                }
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.correlation_id.as_deref() == Some("create-ur")
    })
    .await;

    engine
        .handle_envelope(Envelope::new(
            "prompt-ur",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "sess-ur",
                "prompt": "Run tests after planner step."
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.correlation_id.as_deref() == Some("prompt-ur")
    })
    .await;

    tokio::time::timeout(Duration::from_secs(3), tool_started.notified())
        .await
        .expect("tool emitted after usage_update");

    // Wait until the engine observes the active foreground tool, then wait past the 80ms grace
    // window to prove the grace timer becomes a no-op and never kills the in-flight tool.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            {
                let map = engine.inner.sessions.lock().await;
                if map
                    .get("sess-ur")
                    .is_some_and(|s| s.semantic.has_active_foreground_tools())
                {
                    break;
                }
            }
            let _ = rx.recv().await;
        }
    })
    .await
    .expect("foreground tool observed");

    tokio::time::sleep(Duration::from_millis(140)).await;
    assert_eq!(
        cancel_count.load(Ordering::SeqCst),
        0,
        "grace timer must not cancel while foreground tool is active"
    );
    assert!(
        !cancel_before_tool_done.load(Ordering::SeqCst),
        "session/cancel must not fire before tool completion"
    );

    // Complete tool -> ToolBoundaryReached triggers cancel -> compact -> silent auto-continue.
    finish_tool.notify_one();

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            {
                let map = engine.inner.sessions.lock().await;
                if let Some(sess) = map.get("sess-ur") {
                    let resumed = sess.state.entries.iter().any(|e| {
                        matches!(
                            e,
                            TranscriptEntry::AssistantMessage { text, is_streaming, .. }
                                if text.contains("Resumed after deferred tool completed.")
                                    && !is_streaming
                        )
                    });
                    if resumed && sess.state.header.status == SessionStatus::Idle {
                        break;
                    }
                }
            }
            let _ = rx.recv().await;
        }
    })
    .await
    .expect("deferred tool-boundary compaction + auto-continue finished");

    assert!(!cancel_before_tool_done.load(Ordering::SeqCst));
    assert_eq!(cancel_count.load(Ordering::SeqCst), 1);
    assert_eq!(compact_count.load(Ordering::SeqCst), 1);
    assert_eq!(prompt_count.load(Ordering::SeqCst), 2);
    let map = engine.inner.sessions.lock().await;
    let sess = map.get("sess-ur").unwrap();
    assert!(sess.pending_compaction.is_none());
}

#[tokio::test]
async fn usage_update_without_following_tool_call_cancels_after_grace_and_auto_continues() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let cancel_count = Arc::new(AtomicUsize::new(0));
    let compact_count = Arc::new(AtomicUsize::new(0));
    let prompt_count = Arc::new(AtomicUsize::new(0));

    struct PureTextGraceFactory {
        cancel_count: Arc<AtomicUsize>,
        compact_count: Arc<AtomicUsize>,
        prompt_count: Arc<AtomicUsize>,
    }

    impl AgentTransportFactory for PureTextGraceFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = crate::error::Result<ConnectedTransport>> + Send + 'a>>
        {
            let cancel_count = Arc::clone(&self.cancel_count);
            let compact_count = Arc::clone(&self.compact_count);
            let prompt_count = Arc::clone(&self.prompt_count);
            Box::pin(async move {
                let (client_read, agent_write) = tokio::io::duplex(64 * 1024);
                let (mut agent_read, client_write) = tokio::io::duplex(64 * 1024);
                let agent_write = Arc::new(tokio::sync::Mutex::new(agent_write));
                let cancel_tx_slot: Arc<
                    tokio::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
                > = Arc::new(tokio::sync::Mutex::new(None));

                tokio::spawn(async move {
                    let mut lines = BufReader::new(&mut agent_read).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        let frame: JsonRpcFrame = serde_json::from_str(&line).expect("json-rpc");
                        let Some(method) = frame.method.as_deref() else {
                            continue;
                        };
                        let id = frame.id.clone().map(|v| json!(v)).unwrap_or(json!(0));
                        match method {
                            "initialize" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": {
                                            "loadSession": false,
                                            "sessionCapabilities": { "compact": {} }
                                        },
                                        "agentInfo": { "name": "mock-pure-text-grace", "version": "1.0.0" }
                                    }
                                });
                                let mut w = agent_write.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/new" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": "acp-pure-text-1" }
                                });
                                let mut w = agent_write.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/cancel" => {
                                cancel_count.fetch_add(1, Ordering::SeqCst);
                                if let Some(tx) = cancel_tx_slot.lock().await.take() {
                                    let _ = tx.send(());
                                }
                            }
                            "session/compact" => {
                                compact_count.fetch_add(1, Ordering::SeqCst);
                                for frame_out in [
                                    json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-pure-text-1",
                                            "update": {
                                                "sessionUpdate": "usage_update",
                                                "used": 35000,
                                                "size": 1000000
                                            }
                                        }
                                    }),
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": { "summary": "Compacted pure-text stream." }
                                    }),
                                ] {
                                    let mut w = agent_write.lock().await;
                                    let _ = w.write_all(format!("{frame_out}\n").as_bytes()).await;
                                }
                            }
                            "session/prompt" => {
                                let turn_no = prompt_count.fetch_add(1, Ordering::SeqCst) + 1;
                                if turn_no == 1 {
                                    let (tx, rx) = tokio::sync::oneshot::channel();
                                    *cancel_tx_slot.lock().await = Some(tx);
                                    let w = Arc::clone(&agent_write);
                                    tokio::spawn(async move {
                                        for upd in [
                                            json!({
                                                "sessionUpdate": "usage_update",
                                                "used": 165000,
                                                "size": 1000000
                                            }),
                                            // Additional pure text chunk during grace must NOT suppress cancel.
                                            json!({
                                                "sessionUpdate": "agent_message_chunk",
                                                "content": { "type": "text", "text": "Streaming long answer without tools..." }
                                            }),
                                        ] {
                                            let notif = json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/update",
                                                "params": {
                                                    "sessionId": "acp-pure-text-1",
                                                    "update": upd
                                                }
                                            });
                                            let mut guard = w.lock().await;
                                            let _ = guard
                                                .write_all(format!("{notif}\n").as_bytes())
                                                .await;
                                        }
                                        let _ = rx.await;
                                        let resp = json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": { "stopReason": "cancelled" }
                                        });
                                        let mut guard = w.lock().await;
                                        let _ =
                                            guard.write_all(format!("{resp}\n").as_bytes()).await;
                                    });
                                } else {
                                    for frame_out in [
                                        json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-pure-text-1",
                                                "update": {
                                                    "sessionUpdate": "agent_message_chunk",
                                                    "content": { "type": "text", "text": "Finished pure-text continuation." }
                                                }
                                            }
                                        }),
                                        json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": { "stopReason": "end_turn" }
                                        }),
                                    ] {
                                        let mut w = agent_write.lock().await;
                                        let _ =
                                            w.write_all(format!("{frame_out}\n").as_bytes()).await;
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

    let manifest = load_provider_manifest_str(
        include_str!("../../../../../spec/providers/codex.yaml"),
        "codex.yaml",
    )
    .expect("load codex manifest");
    let mut runtime = RuntimeConfig::default();
    runtime.timeouts.mid_turn_auto_compact_grace = Duration::from_millis(30);

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-pure-text-grace".into(),
            node_name: "Pure Text Grace Node".into(),
            manifests: vec![manifest],
            coalesce_window_ms: 0,
            runtime,
            ..EngineConfig::default()
        },
        Arc::new(PureTextGraceFactory {
            cancel_count: Arc::clone(&cancel_count),
            compact_count: Arc::clone(&compact_count),
            prompt_count: Arc::clone(&prompt_count),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.inner.outbound_tx.subscribe();

    engine
        .handle_envelope(Envelope::new(
            "create-pt",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "sess-pt",
                "workspacePath": "/tmp/acme/demo-app",
                "agentId": "codex",
                "compactionPolicy": {
                    "postTurnAutoCompact": true,
                    "budgetTokens": 150000
                }
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.correlation_id.as_deref() == Some("create-pt")
    })
    .await;

    engine
        .handle_envelope(Envelope::new(
            "prompt-pt",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "sess-pt",
                "prompt": "Write a very long analysis."
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.correlation_id.as_deref() == Some("prompt-pt")
    })
    .await;

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            {
                let map = engine.inner.sessions.lock().await;
                if let Some(sess) = map.get("sess-pt") {
                    let finished = sess.state.entries.iter().any(|e| {
                        matches!(
                            e,
                            TranscriptEntry::AssistantMessage { text, is_streaming, .. }
                                if text.contains("Finished pure-text continuation.")
                                    && !is_streaming
                        )
                    });
                    if finished && sess.state.header.status == SessionStatus::Idle {
                        break;
                    }
                }
            }
            let _ = rx.recv().await;
        }
    })
    .await
    .expect("pure-text grace auto-compact + auto-continue finished");

    assert_eq!(cancel_count.load(Ordering::SeqCst), 1);
    assert_eq!(compact_count.load(Ordering::SeqCst), 1);
    assert_eq!(prompt_count.load(Ordering::SeqCst), 2);
    let map = engine.inner.sessions.lock().await;
    let sess = map.get("sess-pt").unwrap();
    assert!(sess.pending_compaction.is_none());
}
