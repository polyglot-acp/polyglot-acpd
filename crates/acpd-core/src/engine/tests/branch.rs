use super::*;

#[tokio::test]
async fn mainline_reset_cascades_detached_invalidates_upstream_affinity_and_supports_undo() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let rpc_log = Arc::new(Mutex::new(Vec::<String>::new()));

    struct ResetRecordingFactory {
        rpc_log: Arc<Mutex<Vec<String>>>,
    }

    impl AgentTransportFactory for ResetRecordingFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _cwd: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let rpc_log = self.rpc_log.clone();
            Box::pin(async move {
                let (client_r, server_w) = tokio::io::duplex(64 * 1024);
                let (server_r, client_w) = tokio::io::duplex(64 * 1024);
                let server_w = Arc::new(Mutex::new(server_w));
                let mut next_sid = 0u32;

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
                        rpc_log.lock().await.push(method.to_string());
                        match method {
                            "initialize" => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": {
                                            "sessionCapabilities": { "resume": {}, "close": {}, "delete": {}, "fork": {} }
                                        }
                                    }
                                });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/new" => {
                                next_sid += 1;
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": format!("upstream-{next_sid}") }
                                });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/resume" => {
                                let sid = msg["params"]["sessionId"]
                                    .as_str()
                                    .unwrap_or("resumed")
                                    .to_string();
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": sid }
                                });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/prompt" => {
                                let prompt_text = msg["params"]["prompt"][0]["text"]
                                    .as_str()
                                    .unwrap_or("")
                                    .to_string();
                                rpc_log
                                    .lock()
                                    .await
                                    .push(format!("prompt_body:{prompt_text}"));
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "stopReason": "end_turn" }
                                });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            _ => {
                                if let Some(id) = id {
                                    let resp = json!({ "jsonrpc": "2.0", "id": id, "result": {} });
                                    let mut w = server_w.lock().await;
                                    let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                                }
                            }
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

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-reset".to_string(),
            manifests: vec![fake_manifest("codex")],
            coalesce_window_ms: 0,
            ..EngineConfig::default()
        },
        Arc::new(ResetRecordingFactory {
            rpc_log: rpc_log.clone(),
        }),
    )
    .await
    .unwrap();
    let mut rx = engine.inner.outbound_tx.subscribe();

    // Hydrate a session with 2 mainline turns + 1 side branch anchored on turn 2's entry
    engine
        .handle_envelope(Envelope::new(
            "h1",
            "session.hydrate",
            now_rfc3339(),
            json!({
                "sessionId": "s-reset",
                "agentId": "codex",
                "workspacePath": "/tmp/demo",
                "title": "Reset Test",
                "mainlineEpoch": 0,
                "providerAffinities": {
                    "codex": {
                        "acpSessionId": "stale-upstream-0",
                        "syncedEntryCount": 4,
                        "mainlineEpoch": 0
                    }
                },
                "entries": [
                    { "type": "user_prompt", "id": "u1", "timestamp": "2026-12-16T00:00:01Z", "text": "Keep alpha" },
                    { "type": "assistant_message", "id": "a1", "timestamp": "2026-12-16T00:00:02Z", "text": "Alpha answer", "isStreaming": false, "agentId": "codex" },
                    { "type": "user_prompt", "id": "u2", "timestamp": "2026-12-16T00:00:03Z", "text": "Rollback beta secret" },
                    { "type": "assistant_message", "id": "a2", "timestamp": "2026-12-16T00:00:04Z", "text": "Beta secret answer", "isStreaming": false, "agentId": "codex" },
                    { "type": "assistant_message", "id": "b1_m1", "timestamp": "2026-12-16T00:00:05Z", "text": "Side branch note", "isStreaming": false, "agentId": "codex", "branchId": "br-beta" }
                ],
                "sideBranches": [
                    {
                        "branchId": "br-beta",
                        "anchorEntryId": "u2",
                        "agentProfileId": "codex",
                        "status": "active",
                        "mainlineEpoch": 0,
                        "createdAt": "2026-12-16T00:00:05Z"
                    }
                ],
                "branchHandles": [
                    {
                        "branchId": "br-beta",
                        "agentProfileId": "codex",
                        "mainlineEpoch": 0,
                        "acpSessionId": "branch-acp-1",
                        "syncedEntryCount": 1,
                        "status": "active"
                    }
                ]
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("h1")).await;

    // 1. Reset mainline back to a1 -> u2, a2, b1_m1, and br-beta become detached; epoch becomes 1
    engine
        .handle_envelope(Envelope::new(
            "r1",
            "session.mainline.reset",
            now_rfc3339(),
            json!({ "sessionId": "s-reset", "anchorEntryId": "a1" }),
        ))
        .await;
    let reset_res = next_matching(&mut rx, |e| {
        e.message_type == "session.mainline.reset.result"
            && e.correlation_id.as_deref() == Some("r1")
    })
    .await;
    assert_eq!(reset_res.payload["previousEpoch"], 0);
    assert_eq!(reset_res.payload["mainlineEpoch"], 1);
    let detached_entries: Vec<String> =
        serde_json::from_value(reset_res.payload["detachedEntryIds"].clone()).unwrap();
    assert!(detached_entries.contains(&"u2".to_string()));
    assert!(detached_entries.contains(&"a2".to_string()));
    assert!(detached_entries.contains(&"b1_m1".to_string()));
    let detached_branches: Vec<String> =
        serde_json::from_value(reset_res.payload["detachedBranchIds"].clone()).unwrap();
    assert_eq!(detached_branches, vec!["br-beta".to_string()]);
    assert!(!reset_res.payload["invalidatedHandleKeys"]
        .as_array()
        .unwrap()
        .is_empty());

    // 2. Default search hides detached entries; includeDetached: true finds them
    engine
        .handle_envelope(Envelope::new(
            "sr1",
            "session.search",
            now_rfc3339(),
            json!({ "query": "Beta secret" }),
        ))
        .await;
    let sr1 = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("sr1")).await;
    assert!(sr1.payload["hits"].as_array().unwrap().is_empty());

    engine
        .handle_envelope(Envelope::new(
            "sr2",
            "session.search",
            now_rfc3339(),
            json!({ "query": "Beta secret", "includeDetached": true }),
        ))
        .await;
    let sr2 = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("sr2")).await;
    assert!(!sr2.payload["hits"].as_array().unwrap().is_empty());

    // 3. Sending a new prompt must NOT call session/resume on stale-upstream-0, and handoff must NOT contain "Beta secret"
    engine
        .handle_envelope(Envelope::new(
            "p1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-reset", "prompt": "Fresh gamma" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("p1")).await;
    for _ in 0..40 {
        if rpc_log
            .lock()
            .await
            .iter()
            .any(|s| s.starts_with("prompt_body:"))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let log_snapshot = rpc_log.lock().await.clone();
    assert!(
        !log_snapshot.iter().any(|m| m == "session/resume"),
        "invalidated affinity must not resume stale upstream session: {log_snapshot:?}"
    );
    assert!(log_snapshot.iter().any(|m| m == "session/new"));
    let sent_body = log_snapshot
        .iter()
        .find(|m| m.starts_with("prompt_body:"))
        .expect("prompt sent");
    assert!(sent_body.contains("Keep alpha"));
    assert!(
        !sent_body.contains("Beta secret"),
        "rolled-back turns must never leak into fresh hydration: {sent_body}"
    );

    // 4. Undo reset restores u2, a2, b1_m1, and br-beta and advances epoch to 2
    engine
        .handle_envelope(Envelope::new(
            "u_reset",
            "session.mainline.undo_reset",
            now_rfc3339(),
            json!({ "sessionId": "s-reset" }),
        ))
        .await;
    let undo_ack = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("u_reset")).await;
    assert_eq!(undo_ack.payload["ok"], true);
    assert_eq!(undo_ack.payload["session"]["mainlineEpoch"], 2);
    assert_eq!(undo_ack.payload["session"]["activeBranchCount"], 1);
}

#[tokio::test]
async fn branch_terminal_disposal_calls_delete_when_advertised_and_closes_only_otherwise() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    async fn run_disposal_probe(advertise_delete: bool) -> (Vec<String>, Value) {
        let calls = Arc::new(Mutex::new(Vec::<String>::new()));

        struct DisposalFactory {
            advertise_delete: bool,
            calls: Arc<Mutex<Vec<String>>>,
        }

        impl AgentTransportFactory for DisposalFactory {
            fn connect<'a>(
                &'a self,
                _manifest: &'a ProviderManifest,
                _cwd: &'a str,
                _env_overrides: &'a BTreeMap<String, String>,
            ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
                let advertise_delete = self.advertise_delete;
                let calls = self.calls.clone();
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
                            calls.lock().await.push(method.to_string());
                            let result = match method {
                                "initialize" => {
                                    let mut sc = json!({ "close": {}, "resume": {} });
                                    if advertise_delete {
                                        sc["delete"] = json!({});
                                    }
                                    json!({
                                        "protocolVersion": 1,
                                        "agentCapabilities": { "sessionCapabilities": sc }
                                    })
                                }
                                "session/new" => json!({ "sessionId": "main-live-1" }),
                                "session/prompt" => json!({ "stopReason": "end_turn" }),
                                _ => json!({}),
                            };
                            if let Some(id) = id {
                                let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
                                let mut w = server_w.lock().await;
                                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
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

        let engine = AcpdEngine::with_transport_factory(
            EngineConfig {
                node_id: "node-dispose".to_string(),
                manifests: vec![fake_manifest("codex")],
                coalesce_window_ms: 0,
                ..EngineConfig::default()
            },
            Arc::new(DisposalFactory {
                advertise_delete,
                calls: calls.clone(),
            }),
        )
        .await
        .unwrap();
        let mut rx = engine.inner.outbound_tx.subscribe();

        engine
            .handle_envelope(Envelope::new(
                "h",
                "session.hydrate",
                now_rfc3339(),
                json!({
                    "sessionId": "s-disp",
                    "agentId": "codex",
                    "workspacePath": "/tmp/demo",
                    "title": "Dispose Test",
                    "branchHandles": [
                        {
                            "branchId": "br-1",
                            "agentProfileId": "codex",
                            "mainlineEpoch": 0,
                            "acpSessionId": "upstream-br-1",
                            "syncedEntryCount": 1,
                            "status": "active"
                        }
                    ]
                }),
            ))
            .await;
        let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("h")).await;

        // Establish live connection first via a turn
        engine
            .handle_envelope(Envelope::new(
                "p",
                "prompt.send",
                now_rfc3339(),
                json!({ "sessionId": "s-disp", "prompt": "ping" }),
            ))
            .await;
        let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("p")).await;
        for _ in 0..40 {
            if calls.lock().await.iter().any(|m| m == "session/prompt") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        engine
            .handle_envelope(Envelope::new(
                "d",
                "session.branch.dispose",
                now_rfc3339(),
                json!({
                    "sessionId": "s-disp",
                    "branchId": "br-1",
                    "agentProfileId": "codex",
                    "reason": "landed"
                }),
            ))
            .await;
        let disposed = next_matching(&mut rx, |e| {
            e.message_type == "session.branch.disposed" && e.correlation_id.as_deref() == Some("d")
        })
        .await;
        let seen = calls.lock().await.clone();
        (seen, disposed.payload)
    }

    let (calls_with_del, payload_with_del) = run_disposal_probe(true).await;
    assert!(calls_with_del.iter().any(|m| m == "session/close"));
    assert!(calls_with_del.iter().any(|m| m == "session/delete"));
    assert_eq!(payload_with_del["closedUpstream"], true);
    assert_eq!(payload_with_del["deleteOutcome"], "deleted");

    let (calls_no_del, payload_no_del) = run_disposal_probe(false).await;
    assert!(calls_no_del.iter().any(|m| m == "session/close"));
    assert!(!calls_no_del.iter().any(|m| m == "session/delete"));
    assert_eq!(payload_no_del["closedUpstream"], true);
    assert_eq!(payload_no_del["deleteOutcome"], "closed_only");
}
