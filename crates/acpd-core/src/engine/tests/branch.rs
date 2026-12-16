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

#[tokio::test]
async fn m2_broadcast_runs_three_providers_in_parallel_enforces_guards_and_supports_land_prune_peek(
) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    struct BroadcastFakeFactory {
        permission_outcomes: Arc<Mutex<Vec<(String, Value)>>>,
        disposed_methods: Arc<Mutex<Vec<(String, String)>>>,
    }

    impl AgentTransportFactory for BroadcastFakeFactory {
        fn connect<'a>(
            &'a self,
            manifest: &'a ProviderManifest,
            _workspace_path: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let provider_id = manifest.id.clone();
            let perm_log = self.permission_outcomes.clone();
            let disp_log = self.disposed_methods.clone();
            Box::pin(async move {
                let (client_r, mut server_w) = tokio::io::duplex(64 * 1024);
                let (mut server_r, client_w) = tokio::io::duplex(64 * 1024);

                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut server_r);
                    let mut line = String::new();
                    let sid = format!("acp-{provider_id}-example0001");
                    let mut pending_perm_id: Option<Value> = None;

                    loop {
                        line.clear();
                        let Ok(n) = reader.read_line(&mut line).await else {
                            break;
                        };
                        if n == 0 {
                            break;
                        }
                        let Ok(msg) = serde_json::from_str::<Value>(line.trim()) else {
                            continue;
                        };

                        // Record response to our server-initiated permission probe.
                        if pending_perm_id.is_some() && msg.get("id") == pending_perm_id.as_ref() {
                            if let Some(res) = msg.get("result") {
                                perm_log
                                    .lock()
                                    .await
                                    .push((provider_id.clone(), res.clone()));
                            }
                            pending_perm_id = None;
                            continue;
                        }

                        let method = msg
                            .get("method")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        let id = msg.get("id").cloned();

                        if method == "session/close" || method == "session/delete" {
                            disp_log
                                .lock()
                                .await
                                .push((provider_id.clone(), method.clone()));
                        }

                        match method.as_str() {
                            "initialize" => {
                                let caps = if provider_id == "codex" {
                                    json!({ "close": {}, "delete": {}, "fork": {} })
                                } else {
                                    json!({ "close": {} })
                                };
                                let reply = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentInfo": { "name": provider_id, "version": "1.0.0" },
                                        "agentCapabilities": { "sessionCapabilities": caps }
                                    }
                                });
                                let _ = server_w.write_all(format!("{reply}\n").as_bytes()).await;
                                let _ = server_w.flush().await;
                            }
                            "session/new" => {
                                let reply = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": sid }
                                });
                                let _ = server_w.write_all(format!("{reply}\n").as_bytes()).await;
                                let _ = server_w.flush().await;
                            }
                            "session/prompt" => {
                                // Probe read-only guard: `codex` asks for an `edit` (must cancel),
                                // `agy` asks for a `read` (must auto-approve).
                                if provider_id == "codex" || provider_id == "agy" {
                                    let kind = if provider_id == "codex" {
                                        "edit"
                                    } else {
                                        "read"
                                    };
                                    let pid = json!(9001);
                                    pending_perm_id = Some(pid.clone());
                                    let req = json!({
                                        "jsonrpc": "2.0",
                                        "id": pid,
                                        "method": "session/request_permission",
                                        "params": {
                                            "sessionId": sid,
                                            "toolCall": {
                                                "toolCallId": "tc-guard-1",
                                                "title": format!("Probe {kind}"),
                                                "kind": kind,
                                                "status": "pending"
                                            },
                                            "options": [
                                                { "optionId": "allow_once", "name": "Allow", "kind": "allow_once" }
                                            ]
                                        }
                                    });
                                    let _ = server_w.write_all(format!("{req}\n").as_bytes()).await;
                                    let _ = server_w.flush().await;
                                    // Read back the permission response before finishing turn.
                                    line.clear();
                                    if reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                                        if let Ok(resp) = serde_json::from_str::<Value>(line.trim())
                                        {
                                            if let Some(res) = resp.get("result") {
                                                perm_log
                                                    .lock()
                                                    .await
                                                    .push((provider_id.clone(), res.clone()));
                                            }
                                            pending_perm_id = None;
                                        }
                                    }
                                }

                                let chunk = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": sid,
                                        "update": {
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": {
                                                "type": "text",
                                                "text": format!("Reply from {provider_id} on acme/demo-app")
                                            }
                                        }
                                    }
                                });
                                let _ = server_w.write_all(format!("{chunk}\n").as_bytes()).await;
                                let _ = server_w.flush().await;

                                let done = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "stopReason": "end_turn" }
                                });
                                let _ = server_w.write_all(format!("{done}\n").as_bytes()).await;
                                let _ = server_w.flush().await;
                            }
                            _ => {
                                if let Some(req_id) = id {
                                    let reply = json!({
                                        "jsonrpc": "2.0",
                                        "id": req_id,
                                        "result": {}
                                    });
                                    let _ =
                                        server_w.write_all(format!("{reply}\n").as_bytes()).await;
                                    let _ = server_w.flush().await;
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

    let perm_log = Arc::new(Mutex::new(Vec::new()));
    let disp_log = Arc::new(Mutex::new(Vec::new()));
    let factory = Arc::new(BroadcastFakeFactory {
        permission_outcomes: perm_log.clone(),
        disposed_methods: disp_log.clone(),
    });

    let cfg = EngineConfig {
        manifests: vec![
            fake_manifest("codex"),
            fake_manifest("agy"),
            fake_manifest("deepseek"),
        ],
        coalesce_window_ms: 1,
        ..EngineConfig::default()
    };
    let engine = AcpdEngine::with_transport_factory(cfg, factory)
        .await
        .unwrap();
    let mut rx = engine.inner.outbound_tx.subscribe();

    engine
        .handle_envelope(Envelope::new(
            "c1",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "s-m2",
                "agentId": "codex",
                "workspacePath": "/tmp/acme/demo-app",
                "title": "M2 Broadcast"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("c1")).await;

    // Guard 1: fanoutDepth >= 1 must be rejected.
    engine
        .handle_envelope(Envelope::new(
            "g-depth",
            "session.branch.broadcast",
            now_rfc3339(),
            json!({
                "sessionId": "s-m2",
                "prompt": "nested fanout",
                "targets": [{ "agentProfileId": "agy" }],
                "fanoutDepth": 1
            }),
        ))
        .await;
    let err_depth = next_matching(&mut rx, |e| {
        e.message_type == "error" && e.correlation_id.as_deref() == Some("g-depth")
    })
    .await;
    assert_eq!(err_depth.payload["code"], "max_fanout_depth_exceeded");

    // Guard 2: worktree without bypassPermissions=true must be rejected.
    engine
        .handle_envelope(Envelope::new(
            "g-wt",
            "session.branch.broadcast",
            now_rfc3339(),
            json!({
                "sessionId": "s-m2",
                "prompt": "write in wt",
                "targets": [{
                    "agentProfileId": "codex",
                    "worktreePath": "/tmp/acme/wt-1",
                    "bypassPermissions": false
                }]
            }),
        ))
        .await;
    let err_wt = next_matching(&mut rx, |e| {
        e.message_type == "error" && e.correlation_id.as_deref() == Some("g-wt")
    })
    .await;
    assert_eq!(err_wt.payload["code"], "bypass_permissions_required");

    // Happy path: broadcast to 3 models simultaneously.
    engine
        .handle_envelope(Envelope::new(
            "b1",
            "session.branch.broadcast",
            now_rfc3339(),
            json!({
                "sessionId": "s-m2",
                "prompt": "Compare designs",
                "targets": [
                    { "agentProfileId": "codex" },
                    { "agentProfileId": "agy" },
                    { "agentProfileId": "deepseek" }
                ]
            }),
        ))
        .await;
    let b_res = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.broadcast.result"
            && e.correlation_id.as_deref() == Some("b1")
    })
    .await;
    let branches = b_res.payload["branches"].as_array().unwrap();
    assert_eq!(branches.len(), 3);
    let codex_branch = branches[0]["branchId"].as_str().unwrap().to_string();
    let agy_branch = branches[1]["branchId"].as_str().unwrap().to_string();

    // Wait for all 3 parallel branches to finish streaming their assistant reply.
    for _ in 0..80 {
        let count = {
            let map = engine.inner.sessions.lock().await;
            let sess = map.get("s-m2").unwrap();
            sess.state
                .entries
                .iter()
                .filter(|e| {
                    matches!(
                        e,
                        TranscriptEntry::AssistantMessage {
                            branch_id: Some(_),
                            is_streaming: false,
                            ..
                        }
                    )
                })
                .count()
        };
        if count >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Verify read-only permission guard outcomes: codex `edit` -> cancelled, agy `read` -> selected.
    let perms = perm_log.lock().await.clone();
    assert!(
        perms
            .iter()
            .any(|(p, r)| p == "codex" && r["outcome"]["outcome"] == "cancelled"),
        "expected codex edit tool to be cancelled in read-only branch, got: {perms:?}"
    );
    assert!(
        perms
            .iter()
            .any(|(p, r)| p == "agy" && r["outcome"]["outcome"] == "selected"),
        "expected agy read tool to be auto-approved in read-only branch, got: {perms:?}"
    );

    // Land codex branch -> direct insert onto mainline + upstream session/delete.
    engine
        .handle_envelope(Envelope::new(
            "land1",
            "session.branch.land",
            now_rfc3339(),
            json!({
                "sessionId": "s-m2",
                "branchId": codex_branch,
                "disposeUpstream": true
            }),
        ))
        .await;
    let land_res = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.land.result"
            && e.correlation_id.as_deref() == Some("land1")
    })
    .await;
    assert_eq!(land_res.payload["directInserted"], true);
    assert_eq!(land_res.payload["disposedUpstream"], true);

    // Verify codex received session/delete on terminal land.
    let disposed = disp_log.lock().await.clone();
    assert!(disposed
        .iter()
        .any(|(p, m)| p == "codex" && m == "session/delete"));

    // Prune agy branch -> detached + closed_only.
    engine
        .handle_envelope(Envelope::new(
            "prune1",
            "session.branch.prune",
            now_rfc3339(),
            json!({
                "sessionId": "s-m2",
                "branchId": agy_branch
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("prune1")).await;

    // Peek from deepseek branch -> sees landed mainline summary delta + codex sibling summary index.
    let deepseek_branch = branches[2]["branchId"].as_str().unwrap().to_string();
    engine
        .handle_envelope(Envelope::new(
            "peek1",
            "session.branch.peek",
            now_rfc3339(),
            json!({
                "sessionId": "s-m2",
                "branchId": deepseek_branch,
                "includeSiblingSummaries": true
            }),
        ))
        .await;
    let peek_res = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.peek.result"
            && e.correlation_id.as_deref() == Some("peek1")
    })
    .await;
    assert_eq!(
        peek_res.payload["mainlineDelta"].as_array().unwrap().len(),
        1
    );
    let siblings = peek_res.payload["siblingSummaries"].as_array().unwrap();
    assert!(siblings
        .iter()
        .any(|s| s["branchId"] == codex_branch && s["status"] == "landed"));
    assert!(!siblings.iter().any(|s| s["branchId"] == agy_branch));
}

#[tokio::test]
async fn m3_deep_branch_followups_reland_switch_adopted_peer_peek_curation_and_restore() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    struct MultiTurnBranchFactory;

    impl AgentTransportFactory for MultiTurnBranchFactory {
        fn connect<'a>(
            &'a self,
            manifest: &'a ProviderManifest,
            _workspace_path: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let pid = manifest.id.clone();
            Box::pin(async move {
                let (client_r, mut server_w) = tokio::io::duplex(64 * 1024);
                let (mut server_r, client_w) = tokio::io::duplex(64 * 1024);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut server_r);
                    let mut line = String::new();
                    let sid = format!("acp-m3-{pid}");
                    let mut turn_num = 0usize;
                    loop {
                        line.clear();
                        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        let Ok(msg) = serde_json::from_str::<Value>(line.trim()) else {
                            continue;
                        };
                        let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
                        let id = msg.get("id").cloned();
                        match method {
                            "initialize" => {
                                let reply = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentInfo": { "name": pid, "version": "1.0.0" },
                                        "agentCapabilities": { "sessionCapabilities": { "close": {} } }
                                    }
                                });
                                let _ = server_w.write_all(format!("{reply}\n").as_bytes()).await;
                                let _ = server_w.flush().await;
                            }
                            "session/new" => {
                                let reply = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": sid }
                                });
                                let _ = server_w.write_all(format!("{reply}\n").as_bytes()).await;
                                let _ = server_w.flush().await;
                            }
                            "session/prompt" => {
                                turn_num += 1;
                                let chunk = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": sid,
                                        "update": {
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": format!("{pid} turn #{turn_num}") }
                                        }
                                    }
                                });
                                let _ = server_w.write_all(format!("{chunk}\n").as_bytes()).await;
                                let done = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "stopReason": "end_turn" }
                                });
                                let _ = server_w.write_all(format!("{done}\n").as_bytes()).await;
                                let _ = server_w.flush().await;
                            }
                            _ => {
                                if let Some(rid) = id {
                                    let reply =
                                        json!({ "jsonrpc": "2.0", "id": rid, "result": {} });
                                    let _ =
                                        server_w.write_all(format!("{reply}\n").as_bytes()).await;
                                    let _ = server_w.flush().await;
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

    let cfg = EngineConfig {
        manifests: vec![fake_manifest("codex"), fake_manifest("agy")],
        coalesce_window_ms: 1,
        ..EngineConfig::default()
    };
    let engine = AcpdEngine::with_transport_factory(cfg, Arc::new(MultiTurnBranchFactory))
        .await
        .unwrap();
    let mut rx = engine.inner.outbound_tx.subscribe();

    engine
        .handle_envelope(Envelope::new(
            "c1",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "s-m3",
                "agentId": "codex",
                "workspacePath": "/tmp/acme/demo-app",
                "title": "M3 Deep Branches"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("c1")).await;

    // Broadcast to codex & agy.
    engine
        .handle_envelope(Envelope::new(
            "b1",
            "session.branch.broadcast",
            now_rfc3339(),
            json!({
                "sessionId": "s-m3",
                "prompt": "Explore caching strategy",
                "targets": [
                    { "agentProfileId": "codex" },
                    { "agentProfileId": "agy" }
                ]
            }),
        ))
        .await;
    let b_res = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.broadcast.result"
            && e.correlation_id.as_deref() == Some("b1")
    })
    .await;
    let branches = b_res.payload["branches"].as_array().unwrap();
    let codex_br = branches[0]["branchId"].as_str().unwrap().to_string();
    let agy_br = branches[1]["branchId"].as_str().unwrap().to_string();

    // Wait for both initial turns to finish.
    for _ in 0..80 {
        let done_count = {
            let map = engine.inner.sessions.lock().await;
            map.get("s-m3")
                .unwrap()
                .state
                .entries
                .iter()
                .filter(|e| {
                    matches!(
                        e,
                        TranscriptEntry::AssistantMessage {
                            branch_id: Some(_),
                            is_streaming: false,
                            ..
                        }
                    )
                })
                .count()
        };
        if done_count >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // 1. Multi-turn interactive follow-up inside codex branch.
    engine
        .handle_envelope(Envelope::new(
            "s2",
            "session.branch.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-m3",
                "branchId": codex_br,
                "prompt": "Go deeper on LRU eviction"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("s2")).await;
    for _ in 0..80 {
        let has_turn2 = {
            let map = engine.inner.sessions.lock().await;
            map.get("s-m3").unwrap().state.entries.iter().any(|e| {
                matches!(
                    e,
                    TranscriptEntry::AssistantMessage {
                        branch_id: Some(bid),
                        text,
                        is_streaming: false,
                        ..
                    } if bid == &codex_br && text.contains("turn #2")
                )
            })
        };
        if has_turn2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // 2. Peer-awareness read: agy peeks codex's multi-turn transcript.
    engine
        .handle_envelope(Envelope::new(
            "peek-peer",
            "session.branch.peek",
            now_rfc3339(),
            json!({
                "sessionId": "s-m3",
                "branchId": agy_br,
                "readBranchId": codex_br
            }),
        ))
        .await;
    let peer_res = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.peek.result"
            && e.correlation_id.as_deref() == Some("peek-peer")
    })
    .await;
    let peer_entries = peer_res.payload["peerEntries"].as_array().unwrap();
    assert!(
        peer_entries.len() >= 3,
        "expected initial reply + follow-up prompt + turn #2 reply in peerEntries, got {peer_entries:?}"
    );

    // 3. Land codex, then re-land with updated summary in place (replacedExisting == true).
    engine
        .handle_envelope(Envelope::new(
            "land1",
            "session.branch.land",
            now_rfc3339(),
            json!({
                "sessionId": "s-m3",
                "branchId": codex_br,
                "summaryText": "Initial codex summary",
                "disposeUpstream": false
            }),
        ))
        .await;
    let land1 = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.land.result"
            && e.correlation_id.as_deref() == Some("land1")
    })
    .await;
    let first_summary_id = land1.payload["summaryEntryId"]
        .as_str()
        .unwrap()
        .to_string();

    engine
        .handle_envelope(Envelope::new(
            "reland",
            "session.branch.land",
            now_rfc3339(),
            json!({
                "sessionId": "s-m3",
                "branchId": codex_br,
                "summaryText": "Refined codex summary v2",
                "disposeUpstream": false
            }),
        ))
        .await;
    let reland = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.land.result"
            && e.correlation_id.as_deref() == Some("reland")
    })
    .await;
    assert_eq!(reland.payload["summaryEntryId"], first_summary_id);
    assert_eq!(reland.payload["replacedExisting"], true);

    // 4. Switch-adopted to agy -> replaces the mainline summary in place & returns codex to active.
    engine
        .handle_envelope(Envelope::new(
            "switch-adopt",
            "session.branch.land",
            now_rfc3339(),
            json!({
                "sessionId": "s-m3",
                "branchId": agy_br,
                "summaryText": "Adopted agy instead",
                "switchAdopted": true,
                "disposeUpstream": false
            }),
        ))
        .await;
    let sw = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.land.result"
            && e.correlation_id.as_deref() == Some("switch-adopt")
    })
    .await;
    assert_eq!(sw.payload["summaryEntryId"], first_summary_id);
    assert_eq!(sw.payload["replacedExisting"], true);

    // 5. Curate branch metadata (rename, pin, tags).
    engine
        .handle_envelope(Envelope::new(
            "upd1",
            "session.branch.update",
            now_rfc3339(),
            json!({
                "sessionId": "s-m3",
                "branchId": agy_br,
                "title": "Caching winner",
                "pinned": true,
                "tags": ["perf", "adopted"]
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("upd1")).await;

    // 6. Prune codex branch, then restore (Undo prune).
    engine
        .handle_envelope(Envelope::new(
            "pr1",
            "session.branch.prune",
            now_rfc3339(),
            json!({ "sessionId": "s-m3", "branchId": codex_br }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("pr1")).await;

    engine
        .handle_envelope(Envelope::new(
            "res1",
            "session.branch.restore",
            now_rfc3339(),
            json!({ "sessionId": "s-m3", "branchId": codex_br }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("res1")).await;

    let map = engine.inner.sessions.lock().await;
    let sess = map.get("s-m3").unwrap();
    let agy_rec = sess
        .state
        .side_branches
        .iter()
        .find(|b| b.branch_id == agy_br)
        .unwrap();
    assert_eq!(agy_rec.title.as_deref(), Some("Caching winner"));
    assert!(agy_rec.pinned);
    assert_eq!(
        agy_rec.tags,
        vec!["perf".to_string(), "adopted".to_string()]
    );
    assert_eq!(agy_rec.status, SideBranchStatus::Landed);

    let codex_rec = sess
        .state
        .side_branches
        .iter()
        .find(|b| b.branch_id == codex_br)
        .unwrap();
    assert_eq!(codex_rec.status, SideBranchStatus::Active);
    // Broadcast and side-branch turns must never leave mainline stuck in Running.
    assert_eq!(sess.state.header.status, crate::hub::SessionStatus::Idle);

    // Mainline handoff summary must exclude un-landed side-branch entries (codex_br),
    // while keeping landed mainline entries and isolating sibling branches.
    let main_handoff = crate::engine::session::build_handoff_summary(&sess.state.entries, false)
        .unwrap_or_default();
    assert!(
        !main_handoff.contains("codex reply"),
        "mainline handoff must not include un-landed side-branch entries: {main_handoff}"
    );
    let codex_handoff = crate::engine::session::build_handoff_summary_for_branch(
        &sess.state.entries,
        false,
        Some(&codex_br),
    )
    .unwrap_or_default();
    assert!(
        codex_handoff.contains("codex"),
        "branch-scoped handoff should include target branch entries: {codex_handoff}"
    );
}
