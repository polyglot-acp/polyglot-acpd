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

#[tokio::test]
async fn full_stateless_engine_session_prompt_approval_hydrate_and_switch() {
    let yaml = include_str!("../../../../spec/providers/antigravity.yaml");
    let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "test-node".to_string(),
            node_name: "Test Node".to_string(),
            node_kind: NodeKind::AcpdDaemon,
            providers_dir: None,
            manifests: vec![manifest],
            coalesce_window_ms: 8,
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

    let yaml = include_str!("../../../../spec/providers/antigravity.yaml");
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

    let yaml = include_str!("../../../../spec/providers/antigravity.yaml");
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

    let blocks = build_blocks_from_attachments(&req.prompt, &req.attachments);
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
    let blocks = build_blocks_from_attachments(&req.prompt, &req.attachments);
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
    let blocks = build_blocks_from_attachments(&req.prompt, &req.attachments);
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
async fn tier1_native_steering_uses_underscore_method_and_prompt_required_fallback() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::sync::Notify;

    let steer_calls = Arc::new(Mutex::new(Vec::<Value>::new()));
    let prompt_calls = Arc::new(Mutex::new(Vec::<Value>::new()));
    let turn1_gate = Arc::new(Notify::new());

    struct Tier1SteerFactory {
        steer_calls: Arc<Mutex<Vec<Value>>>,
        prompt_calls: Arc<Mutex<Vec<Value>>>,
        turn1_gate: Arc<Notify>,
        prompt_count: Arc<AtomicUsize>,
    }

    impl AgentTransportFactory for Tier1SteerFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _cwd: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let steer_calls = self.steer_calls.clone();
            let prompt_calls = self.prompt_calls.clone();
            let turn1_gate = self.turn1_gate.clone();
            let prompt_count = self.prompt_count.clone();
            Box::pin(async move {
                let (client_r, server_w) = tokio::io::duplex(64 * 1024);
                let (server_r, client_w) = tokio::io::duplex(64 * 1024);
                let server_w = Arc::new(Mutex::new(server_w));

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
                                        "agentCapabilities": { "loadSession": false },
                                        "agentInfo": { "name": "codex-acp", "version": "2.13.0" },
                                        "_meta": { "steering": { "supported": true } }
                                    }
                                });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/new" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": "acp-codex-1" }
                                });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/prompt" => {
                                prompt_calls.lock().await.push(msg.clone());
                                let n = prompt_count.fetch_add(1, Ordering::SeqCst);
                                let w_clone = server_w.clone();
                                let gate = turn1_gate.clone();
                                tokio::spawn(async move {
                                    if n == 0 {
                                        gate.notified().await;
                                    }
                                    let resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": { "stopReason": "end_turn" }
                                    });
                                    let mut w = w_clone.lock().await;
                                    let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                                });
                            }
                            "_session/steering" => {
                                steer_calls.lock().await.push(msg.clone());
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "outcome": "injected" }
                                });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            _ => {}
                        }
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

    let factory = Arc::new(Tier1SteerFactory {
        steer_calls: steer_calls.clone(),
        prompt_calls: prompt_calls.clone(),
        turn1_gate: turn1_gate.clone(),
        prompt_count: Arc::new(AtomicUsize::new(0)),
    });
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            manifests: vec![fake_manifest("codex")],
            coalesce_window_ms: 0,
            ..EngineConfig::default()
        },
        factory,
    )
    .await
    .expect("engine");
    let mut rx = engine.inner.outbound_tx.subscribe();

    engine
        .handle_envelope(Envelope::new(
            "c1",
            "session.create",
            now_rfc3339(),
            json!({ "sessionId": "s-steer-1", "agentId": "codex", "workspacePath": "/repo" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("c1")).await;

    // Kick off turn 1
    engine
        .handle_envelope(Envelope::new(
            "p1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-steer-1", "prompt": "Start refactor" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("p1")).await;

    // Wait until prompt 1 reaches the mock agent
    for _ in 0..40 {
        if !prompt_calls.lock().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert_eq!(prompt_calls.lock().await.len(), 1);

    // AgentDescriptor.supports_native_steer should now be dynamically true!
    let agents = engine.inner.agents.lock().await;
    assert!(
        agents
            .iter()
            .find(|a| a.id == "codex")
            .unwrap()
            .supports_native_steer
    );
    drop(agents);

    // Send mid-turn steer
    engine
        .handle_envelope(Envelope::new(
            "st1",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-steer-1",
                "prompt": "Keep public API intact",
                "dispatchMode": "steer"
            }),
        ))
        .await;
    let ack = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("st1")).await;
    assert_eq!(ack.payload["detail"], "steered");

    let recorded = steer_calls.lock().await;
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0]["method"], "_session/steering");
    assert_eq!(
        recorded[0]["params"]["_meta"]["steering"]["idleBehavior"],
        "promptRequired"
    );
    drop(recorded);

    // Release turn 1 cleanly
    turn1_gate.notify_one();
    tokio::time::sleep(Duration::from_millis(50)).await;
}

#[tokio::test]
async fn tier2_tool_boundary_steer_ignores_background_and_drains_before_fifo_queue() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::sync::Notify;

    let prompts_seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let cancel_count = Arc::new(AtomicUsize::new(0));
    let fg_tool_done = Arc::new(Notify::new());
    let turn1_cancelled = Arc::new(Notify::new());
    let server_writer_slot: Arc<Mutex<Option<Arc<Mutex<tokio::io::DuplexStream>>>>> =
        Arc::new(Mutex::new(None));

    struct Tier2BoundaryFactory {
        prompts_seen: Arc<Mutex<Vec<String>>>,
        cancel_count: Arc<AtomicUsize>,
        fg_tool_done: Arc<Notify>,
        turn1_cancelled: Arc<Notify>,
        server_writer_slot: Arc<Mutex<Option<Arc<Mutex<tokio::io::DuplexStream>>>>>,
    }

    impl AgentTransportFactory for Tier2BoundaryFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _cwd: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let prompts_seen = self.prompts_seen.clone();
            let cancel_count = self.cancel_count.clone();
            let fg_tool_done = self.fg_tool_done.clone();
            let turn1_cancelled = self.turn1_cancelled.clone();
            let server_writer_slot = self.server_writer_slot.clone();
            Box::pin(async move {
                let (client_r, server_w) = tokio::io::duplex(64 * 1024);
                let (server_r, client_w) = tokio::io::duplex(64 * 1024);
                let server_w = Arc::new(Mutex::new(server_w));
                *server_writer_slot.lock().await = Some(server_w.clone());

                tokio::spawn(async move {
                    let mut reader = BufReader::new(server_r);
                    let mut line = String::new();
                    let mut turn_idx = 0usize;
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
                                // No native steering advertised (like agy 1.5.31)
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": { "loadSession": false },
                                        "agentInfo": { "name": "agy", "version": "1.5.31" }
                                    }
                                });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/new" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": "acp-agy-1" }
                                });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/cancel" => {
                                cancel_count.fetch_add(1, Ordering::SeqCst);
                                turn1_cancelled.notify_one();
                            }
                            "session/prompt" => {
                                let text = msg["params"]["prompt"][0]["text"]
                                    .as_str()
                                    .unwrap_or("")
                                    .to_string();
                                prompts_seen.lock().await.push(text);
                                let cur = turn_idx;
                                turn_idx += 1;
                                let w_clone = server_w.clone();
                                let cancelled_notify = turn1_cancelled.clone();
                                let fg_done = fg_tool_done.clone();
                                tokio::spawn(async move {
                                    if cur == 0 {
                                        // Emit 1 detached background cron + 1 foreground edit tool
                                        let bg = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-agy-1",
                                                "update": {
                                                    "sessionUpdate": "tool_call",
                                                    "toolCallId": "cron_1",
                                                    "title": "schedule",
                                                    "status": "in_progress",
                                                    "rawInput": { "CronExpression": "*/5 * * * *", "Prompt": "check" }
                                                }
                                            }
                                        });
                                        let fg = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-agy-1",
                                                "update": {
                                                    "sessionUpdate": "tool_call",
                                                    "toolCallId": "fg_edit_1",
                                                    "title": "edit_file",
                                                    "kind": "edit",
                                                    "status": "in_progress"
                                                }
                                            }
                                        });
                                        {
                                            let mut w = w_clone.lock().await;
                                            let _ = w
                                                .write_all(format!("{bg}\n{fg}\n").as_bytes())
                                                .await;
                                        }
                                        // Wait for test harness to finish foreground tool, then wait for cancel
                                        fg_done.notified().await;
                                        let fg_complete = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-agy-1",
                                                "update": {
                                                    "sessionUpdate": "tool_call_update",
                                                    "toolCallId": "fg_edit_1",
                                                    "status": "completed"
                                                }
                                            }
                                        });
                                        {
                                            let mut w = w_clone.lock().await;
                                            let _ = w
                                                .write_all(format!("{fg_complete}\n").as_bytes())
                                                .await;
                                        }
                                        cancelled_notify.notified().await;
                                        let resp = json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": { "stopReason": "cancelled" }
                                        });
                                        let mut w = w_clone.lock().await;
                                        let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                                    } else {
                                        let resp = json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": { "stopReason": "end_turn" }
                                        });
                                        let mut w = w_clone.lock().await;
                                        let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                                    }
                                });
                            }
                            _ => {}
                        }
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

    let factory = Arc::new(Tier2BoundaryFactory {
        prompts_seen: prompts_seen.clone(),
        cancel_count: cancel_count.clone(),
        fg_tool_done: fg_tool_done.clone(),
        turn1_cancelled: turn1_cancelled.clone(),
        server_writer_slot,
    });
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 0,
            ..EngineConfig::default()
        },
        factory,
    )
    .await
    .expect("engine");
    let mut rx = engine.inner.outbound_tx.subscribe();

    engine
        .handle_envelope(Envelope::new(
            "c1",
            "session.create",
            now_rfc3339(),
            json!({ "sessionId": "s-t2", "agentId": "agy", "workspacePath": "/repo" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("c1")).await;

    engine
        .handle_envelope(Envelope::new(
            "p1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-t2", "prompt": "Turn 1 work" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("p1")).await;

    // Wait for foreground tool to be observed in semantic aggregator
    for _ in 0..40 {
        let active = {
            let map = engine.inner.sessions.lock().await;
            map.get("s-t2")
                .is_some_and(|s| s.semantic.has_active_foreground_tools())
        };
        if active {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // 1. Enqueue a FIFO prompt
    engine
        .handle_envelope(Envelope::new(
            "q1",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-t2",
                "prompt": "FIFO follow-up",
                "dispatchMode": "enqueue"
            }),
        ))
        .await;
    let q_ack = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("q1")).await;
    assert_eq!(q_ack.payload["detail"], "queued");

    // 2. Send Tier-2 steer -> should wait at tool boundary without cancelling yet!
    engine
        .handle_envelope(Envelope::new(
            "st1",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-t2",
                "prompt": "Urgent steer",
                "dispatchMode": "steer"
            }),
        ))
        .await;
    let st_ack = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("st1")).await;
    assert_eq!(st_ack.payload["detail"], "steer_awaiting_tool_boundary");
    assert_eq!(cancel_count.load(Ordering::SeqCst), 0);

    // 3. Complete foreground edit tool -> ToolBoundaryReached triggers cancel automatically
    //    (ignoring the still-running `cron_1` background schedule!), then drains steer BEFORE FIFO!
    fg_tool_done.notify_one();

    for _ in 0..80 {
        if prompts_seen.lock().await.len() == 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(cancel_count.load(Ordering::SeqCst), 1);
    assert_eq!(
        *prompts_seen.lock().await,
        vec!["Turn 1 work", "Urgent steer", "FIFO follow-up"]
    );

    // Verify background cron task survived normal turn settlement
    let map = engine.inner.sessions.lock().await;
    let sess = map.get("s-t2").unwrap();
    assert_eq!(sess.semantic.active_background_count(), 1);
    assert_eq!(sess.steer_phase, SteerPhase::Idle);
    assert!(sess.steer_buffer.is_empty());
    assert!(sess.queued_prompts.is_empty());
}

#[tokio::test]
async fn force_interrupt_with_empty_text_block_never_appends_empty_user_prompt() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::sync::Notify;

    let cancel_count = Arc::new(AtomicUsize::new(0));
    let prompts_seen = Arc::new(Mutex::new(Vec::<String>::new()));

    struct ForceEscalationFactory {
        cancel_count: Arc<AtomicUsize>,
        prompts_seen: Arc<Mutex<Vec<String>>>,
    }

    impl AgentTransportFactory for ForceEscalationFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _cwd: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let cancel_count = self.cancel_count.clone();
            let prompts_seen = self.prompts_seen.clone();
            Box::pin(async move {
                let (client_r, server_w) = tokio::io::duplex(64 * 1024);
                let (server_r, client_w) = tokio::io::duplex(64 * 1024);
                let server_w = Arc::new(Mutex::new(server_w));
                let cancel_notify = Arc::new(Notify::new());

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
                                    "result": { "protocolVersion": 1, "agentCapabilities": {} }
                                });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/new" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": "acp-force-1" }
                                });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/cancel" => {
                                cancel_count.fetch_add(1, Ordering::SeqCst);
                                cancel_notify.notify_waiters();
                            }
                            "session/prompt" => {
                                let text = msg["params"]["prompt"][0]["text"]
                                    .as_str()
                                    .unwrap_or("")
                                    .to_string();
                                let mut seen = prompts_seen.lock().await;
                                seen.push(text.clone());
                                let turn_num = seen.len();
                                drop(seen);

                                let w_clone = server_w.clone();
                                let c_notify = cancel_notify.clone();
                                tokio::spawn(async move {
                                    if turn_num == 1 {
                                        let fg_start = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-force-1",
                                                "update": {
                                                    "sessionUpdate": "tool_call",
                                                    "toolCallId": "sleep_45",
                                                    "title": "run_command",
                                                    "kind": "execute",
                                                    "status": "in_progress"
                                                }
                                            }
                                        });
                                        {
                                            let mut w = w_clone.lock().await;
                                            let _ = w
                                                .write_all(format!("{fg_start}\n").as_bytes())
                                                .await;
                                        }
                                        c_notify.notified().await;
                                        let resp = json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": { "stopReason": "cancelled" }
                                        });
                                        let mut w = w_clone.lock().await;
                                        let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                                    } else {
                                        let resp = json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": { "stopReason": "end_turn" }
                                        });
                                        let mut w = w_clone.lock().await;
                                        let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                                    }
                                });
                            }
                            _ => {}
                        }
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

    let factory = Arc::new(ForceEscalationFactory {
        cancel_count: cancel_count.clone(),
        prompts_seen: prompts_seen.clone(),
    });
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 0,
            ..EngineConfig::default()
        },
        factory,
    )
    .await
    .expect("engine");
    let mut rx = engine.inner.outbound_tx.subscribe();

    engine
        .handle_envelope(Envelope::new(
            "c1",
            "session.create",
            now_rfc3339(),
            json!({ "sessionId": "s-force", "agentId": "agy", "workspacePath": "/repo" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("c1")).await;

    engine
        .handle_envelope(Envelope::new(
            "p1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-force", "prompt": "Sleep 45s" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("p1")).await;

    for _ in 0..40 {
        let active = {
            let map = engine.inner.sessions.lock().await;
            map.get("s-force")
                .is_some_and(|s| s.semantic.has_active_foreground_tools())
        };
        if active {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // 1. Buffer graceful steer -> awaits tool boundary
    engine
        .handle_envelope(Envelope::new(
            "st1",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-force",
                "prompt": "Goodnight steer",
                "dispatchMode": "steer"
            }),
        ))
        .await;
    let st_ack = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("st1")).await;
    assert_eq!(st_ack.payload["detail"], "steer_awaiting_tool_boundary");

    // 2. Click "Force now" with empty prompt AND empty text ContentBlock (exact Flutter payload)
    engine
        .handle_envelope(Envelope::new(
            "st-force",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-force",
                "prompt": "",
                "blocks": [{ "type": "text", "text": "" }],
                "dispatchMode": "steer",
                "forceInterrupt": true
            }),
        ))
        .await;
    let f_ack = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("st-force")).await;
    assert_eq!(f_ack.payload["detail"], "steer_cancelling");

    for _ in 0..80 {
        let idle = {
            let map = engine.inner.sessions.lock().await;
            map.get("s-force").is_some_and(|s| {
                s.state.header.status == SessionStatus::Idle && s.steer_buffer.is_empty()
            })
        };
        if idle && prompts_seen.lock().await.len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert_eq!(cancel_count.load(Ordering::SeqCst), 1);
    assert_eq!(
        *prompts_seen.lock().await,
        vec!["Sleep 45s", "Goodnight steer"]
    );

    // 3. Stale forceInterrupt after turn already became idle must be a safe noop
    engine
        .handle_envelope(Envelope::new(
            "st-late",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-force",
                "prompt": "",
                "blocks": [{ "type": "text", "text": "" }],
                "dispatchMode": "steer",
                "forceInterrupt": true
            }),
        ))
        .await;
    let late_ack = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("st-late")).await;
    assert_eq!(late_ack.payload["detail"], "already_idle");

    let map = engine.inner.sessions.lock().await;
    let sess = map.get("s-force").unwrap();
    let user_prompts: Vec<&str> = sess
        .state
        .entries
        .iter()
        .filter_map(|e| match e {
            crate::hub::TranscriptEntry::UserPrompt { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(user_prompts, vec!["Sleep 45s", "Goodnight steer"]);
}

#[tokio::test]
async fn agy_non_daemon_schedule_yields_foreground_turn_allows_followup_and_wakes_on_timer() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::sync::Notify;

    let timer_fire = Arc::new(Notify::new());
    let prompts_seen = Arc::new(Mutex::new(Vec::<String>::new()));

    struct AgyScheduleHoldFactory {
        timer_fire: Arc<Notify>,
        prompts_seen: Arc<Mutex<Vec<String>>>,
    }

    impl AgentTransportFactory for AgyScheduleHoldFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _cwd: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let timer_fire = self.timer_fire.clone();
            let prompts_seen = self.prompts_seen.clone();
            Box::pin(async move {
                let (client_r, server_w) = tokio::io::duplex(64 * 1024);
                let (server_r, client_w) = tokio::io::duplex(64 * 1024);
                let server_w = Arc::new(Mutex::new(server_w));
                let pending_prompt_id: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));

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
                                    "result": { "protocolVersion": 1, "agentCapabilities": {} }
                                });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/new" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": "acp-sched-1" }
                                });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/prompt" => {
                                let text = msg["params"]["prompt"][0]["text"]
                                    .as_str()
                                    .unwrap_or("")
                                    .to_string();
                                let mut seen = prompts_seen.lock().await;
                                seen.push(text.clone());
                                let turn_num = seen.len();
                                drop(seen);

                                // Exact live agy behavior: if an earlier prompt is waiting on
                                // schedule, receiving a new prompt immediately resolves the old
                                // prompt with end_turn (0ms) while keeping the timer alive!
                                if let Some(prev_id) = pending_prompt_id.lock().await.take() {
                                    let resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": prev_id,
                                        "result": { "stopReason": "end_turn" }
                                    });
                                    let mut w = server_w.lock().await;
                                    let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                                }
                                *pending_prompt_id.lock().await = id.clone();

                                let w_clone = server_w.clone();
                                let fire = timer_fire.clone();
                                let pending_slot = pending_prompt_id.clone();
                                tokio::spawn(async move {
                                    if turn_num == 1 {
                                        let frames = vec![
                                            json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/update",
                                                "params": {
                                                    "sessionId": "acp-sched-1",
                                                    "update": {
                                                        "sessionUpdate": "tool_call",
                                                        "toolCallId": "sched_60",
                                                        "title": "Run schedule",
                                                        "kind": "other",
                                                        "status": "in_progress",
                                                        "rawInput": { "DurationSeconds": 60, "Prompt": "drink water" }
                                                    }
                                                }
                                            }),
                                            json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/update",
                                                "params": {
                                                    "sessionId": "acp-sched-1",
                                                    "update": {
                                                        "sessionUpdate": "agent_message_chunk",
                                                        "content": { "type": "text", "text": "Timer set!" }
                                                    }
                                                }
                                            }),
                                            json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/update",
                                                "params": {
                                                    "sessionId": "acp-sched-1",
                                                    "update": {
                                                        "sessionUpdate": "usage_update",
                                                        "used": 1000,
                                                        "size": 100000,
                                                        "_meta": { "antigravity": { "turnUsage": { "inputTokens": 900, "outputTokens": 100 } } }
                                                    }
                                                }
                                            }),
                                        ];
                                        for f in frames {
                                            let mut w = w_clone.lock().await;
                                            let _ = w.write_all(format!("{f}\n").as_bytes()).await;
                                        }
                                        // Hold session/prompt open until timer fires (or superseded)!
                                        fire.notified().await;
                                        let wakeup_frames = vec![
                                            json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/update",
                                                "params": {
                                                    "sessionId": "acp-sched-1",
                                                    "update": {
                                                        "sessionUpdate": "tool_call_update",
                                                        "toolCallId": "sched_60",
                                                        "status": "completed"
                                                    }
                                                }
                                            }),
                                            json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/update",
                                                "params": {
                                                    "sessionId": "acp-sched-1",
                                                    "update": {
                                                        "sessionUpdate": "agent_message_chunk",
                                                        "content": { "type": "text", "text": "Time to drink water!" }
                                                    }
                                                }
                                            }),
                                        ];
                                        for f in wakeup_frames {
                                            let mut w = w_clone.lock().await;
                                            let _ = w.write_all(format!("{f}\n").as_bytes()).await;
                                        }
                                        if let Some(active_id) = pending_slot.lock().await.take() {
                                            let resp = json!({
                                                "jsonrpc": "2.0",
                                                "id": active_id,
                                                "result": { "stopReason": "end_turn" }
                                            });
                                            let mut w = w_clone.lock().await;
                                            let _ =
                                                w.write_all(format!("{resp}\n").as_bytes()).await;
                                        }
                                    } else {
                                        let frames = vec![
                                            json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/update",
                                                "params": {
                                                    "sessionId": "acp-sched-1",
                                                    "update": {
                                                        "sessionUpdate": "agent_message_chunk",
                                                        "content": { "type": "text", "text": "PONG" }
                                                    }
                                                }
                                            }),
                                            json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/update",
                                                "params": {
                                                    "sessionId": "acp-sched-1",
                                                    "update": {
                                                        "sessionUpdate": "usage_update",
                                                        "used": 1200,
                                                        "size": 100000,
                                                        "_meta": { "antigravity": { "turnUsage": { "inputTokens": 1100, "outputTokens": 100 } } }
                                                    }
                                                }
                                            }),
                                        ];
                                        for f in frames {
                                            let mut w = w_clone.lock().await;
                                            let _ = w.write_all(format!("{f}\n").as_bytes()).await;
                                        }
                                    }
                                });
                            }
                            _ => {}
                        }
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

    let factory = Arc::new(AgyScheduleHoldFactory {
        timer_fire: timer_fire.clone(),
        prompts_seen: prompts_seen.clone(),
    });
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 0,
            ..EngineConfig::default()
        },
        factory,
    )
    .await
    .expect("engine");
    let mut rx = engine.inner.outbound_tx.subscribe();

    engine
        .handle_envelope(Envelope::new(
            "c1",
            "session.create",
            now_rfc3339(),
            json!({ "sessionId": "s-sched", "agentId": "agy", "workspacePath": "/repo" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("c1")).await;

    // 1. Prompt 1 sets a 60s schedule and holds session/prompt open -> must soft-yield to Idle!
    engine
        .handle_envelope(Envelope::new(
            "p1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-sched", "prompt": "Set 60s timer" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("p1")).await;

    for _ in 0..50 {
        let yielded = {
            let map = engine.inner.sessions.lock().await;
            map.get("s-sched").is_some_and(|s| {
                s.state.header.status == SessionStatus::Idle
                    && s.semantic.active_background_count() == 1
                    && s.detached_bg_wait_gen.is_some()
            })
        };
        if yielded {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get("s-sched").unwrap();
        assert_eq!(sess.state.header.status, SessionStatus::Idle);
        assert_eq!(sess.semantic.active_background_count(), 1);
    }

    // 2. Follow-up prompt arrives while timer is still ticking -> runs IMMEDIATELY (not queued!)
    engine
        .handle_envelope(Envelope::new(
            "p2",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-sched", "prompt": "PING" }),
        ))
        .await;
    let p2_ack = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("p2")).await;
    assert_eq!(p2_ack.payload["detail"], "accepted");

    // Wait for Turn 2 ("PONG") to ALSO soft-yield cleanly to Idle while timer is still running!
    for _ in 0..50 {
        let ready = {
            let map = engine.inner.sessions.lock().await;
            map.get("s-sched").is_some_and(|s| {
                s.state.header.status == SessionStatus::Idle
                    && s.state.entries.iter().any(|e| match e {
                        crate::hub::TranscriptEntry::AssistantMessage {
                            text,
                            is_streaming,
                            ..
                        } => text.contains("PONG") && !is_streaming,
                        _ => false,
                    })
            })
        };
        if ready {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(*prompts_seen.lock().await, vec!["Set 60s timer", "PING"]);

    // 3. Now fire the 60s background timer -> clears BackgroundTasksStrip, wakes cleanly, settles Idle!
    timer_fire.notify_one();
    for _ in 0..50 {
        let done = {
            let map = engine.inner.sessions.lock().await;
            map.get("s-sched").is_some_and(|s| {
                s.state.header.status == SessionStatus::Idle
                    && s.semantic.active_background_count() == 0
                    && s.detached_bg_wait_gen.is_none()
                    && s.state.entries.iter().any(|e| match e {
                        crate::hub::TranscriptEntry::AssistantMessage {
                            text,
                            is_streaming,
                            ..
                        } => text.contains("Time to drink water!") && !is_streaming,
                        _ => false,
                    })
            })
        };
        if done {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    let map = engine.inner.sessions.lock().await;
    let sess = map.get("s-sched").unwrap();
    assert_eq!(sess.state.header.status, SessionStatus::Idle);
    assert_eq!(sess.semantic.active_background_count(), 0);
    assert!(sess.detached_bg_wait_gen.is_none());
}

#[tokio::test]
async fn busy_deferred_config_snapshots_per_queued_prompt_and_guards_provider_switch() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::sync::Notify;

    let events_log = Arc::new(Mutex::new(Vec::<String>::new()));
    let turn1_gate = Arc::new(Notify::new());

    struct ConfigQueueFactory {
        events_log: Arc<Mutex<Vec<String>>>,
        turn1_gate: Arc<Notify>,
        prompt_count: Arc<AtomicUsize>,
    }

    impl AgentTransportFactory for ConfigQueueFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _cwd: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let events_log = self.events_log.clone();
            let turn1_gate = self.turn1_gate.clone();
            let prompt_count = self.prompt_count.clone();
            Box::pin(async move {
                let (client_r, server_w) = tokio::io::duplex(64 * 1024);
                let (server_r, client_w) = tokio::io::duplex(64 * 1024);
                let server_w = Arc::new(Mutex::new(server_w));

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
                                        "agentCapabilities": {},
                                        "agentInfo": { "name": "agy", "version": "1.5.31" }
                                    }
                                });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/new" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "sessionId": "acp-cfg-1",
                                        "configOptions": [{
                                            "id": "model",
                                            "category": "model",
                                            "name": "Model",
                                            "currentValue": "model-a",
                                            "options": [
                                                { "value": "model-a", "name": "Model A" },
                                                { "value": "model-b", "name": "Model B" }
                                            ]
                                        }]
                                    }
                                });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/set_config_option" => {
                                let cid = msg["params"]["configId"].as_str().unwrap_or("");
                                let val = msg["params"]["value"].as_str().unwrap_or("");
                                events_log.lock().await.push(format!("config:{cid}={val}"));
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "configOptions": [{
                                            "id": "model",
                                            "category": "model",
                                            "name": "Model",
                                            "currentValue": val,
                                            "options": [
                                                { "value": "model-a", "name": "Model A" },
                                                { "value": "model-b", "name": "Model B" }
                                            ]
                                        }]
                                    }
                                });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/prompt" => {
                                let text = msg["params"]["prompt"][0]["text"]
                                    .as_str()
                                    .unwrap_or("")
                                    .to_string();
                                events_log.lock().await.push(format!("prompt:{text}"));
                                let n = prompt_count.fetch_add(1, Ordering::SeqCst);
                                let w_clone = server_w.clone();
                                let gate = turn1_gate.clone();
                                tokio::spawn(async move {
                                    if n == 0 {
                                        gate.notified().await;
                                    }
                                    let resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": { "stopReason": "end_turn" }
                                    });
                                    let mut w = w_clone.lock().await;
                                    let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                                });
                            }
                            _ => {}
                        }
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

    let factory = Arc::new(ConfigQueueFactory {
        events_log: events_log.clone(),
        turn1_gate: turn1_gate.clone(),
        prompt_count: Arc::new(AtomicUsize::new(0)),
    });
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            manifests: vec![fake_manifest("agy"), fake_manifest("codex")],
            coalesce_window_ms: 0,
            ..EngineConfig::default()
        },
        factory,
    )
    .await
    .expect("engine");
    let mut rx = engine.inner.outbound_tx.subscribe();

    engine
        .handle_envelope(Envelope::new(
            "c1",
            "session.create",
            now_rfc3339(),
            json!({ "sessionId": "s-cfg", "agentId": "agy", "workspacePath": "/repo" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("c1")).await;

    // Start turn 1 on model-a
    engine
        .handle_envelope(Envelope::new(
            "p1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-cfg", "prompt": "P1" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("p1")).await;
    for _ in 0..40 {
        if !events_log.lock().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Attempt provider switch while busy -> rejected with session_busy
    engine
        .handle_envelope(Envelope::new(
            "sw1",
            "session.switch_provider",
            now_rfc3339(),
            json!({ "sessionId": "s-cfg", "targetAgentId": "codex" }),
        ))
        .await;
    let sw_err = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("sw1")).await;
    assert_eq!(sw_err.message_type, "error");
    assert_eq!(sw_err.payload["code"], "session_busy");

    // Enqueue P2 while still on model-a
    engine
        .handle_envelope(Envelope::new(
            "q1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-cfg", "prompt": "P2", "dispatchMode": "enqueue" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("q1")).await;

    // Switch model to model-b while busy -> must defer ACP RPC until turn boundary!
    engine
        .handle_envelope(Envelope::new(
            "cfg1",
            "session.config.set",
            now_rfc3339(),
            json!({ "sessionId": "s-cfg", "configId": "model", "value": "model-b" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("cfg1")).await;
    // Still NO mid-turn set_config_option RPC!
    assert_eq!(*events_log.lock().await, vec!["prompt:P1"]);

    // Enqueue P3 after switching to model-b -> captures model=model-b snapshot
    engine
        .handle_envelope(Envelope::new(
            "q2",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-cfg", "prompt": "P3", "dispatchMode": "enqueue" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("q2")).await;

    // Release P1 -> P2 runs on model-a, then model switches cleanly to model-b before P3!
    turn1_gate.notify_one();
    for _ in 0..80 {
        if events_log.lock().await.len() == 4 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        *events_log.lock().await,
        vec![
            "prompt:P1",
            "prompt:P2",
            "config:model=model-b",
            "prompt:P3"
        ]
    );
}
