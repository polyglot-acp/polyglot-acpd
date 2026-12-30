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
    let policy = crate::config::HostPolicy::polyglot();
    let main_handoff =
        crate::engine::session::build_handoff_summary(&sess.state.entries, false, &policy)
            .unwrap_or_default();
    assert!(
        !main_handoff.contains("codex reply"),
        "mainline handoff must not include un-landed side-branch entries: {main_handoff}"
    );
    let codex_handoff = crate::engine::session::build_handoff_summary_for_branch(
        &sess.state.entries,
        false,
        Some(&codex_br),
        &policy,
    )
    .unwrap_or_default();
    assert!(
        codex_handoff.contains("codex"),
        "branch-scoped handoff should include target branch entries: {codex_handoff}"
    );
}

#[test]
// Legacy test complexity (29/25); split during follow-up refactor.
#[allow(clippy::cognitive_complexity)]
fn p0_02_p0_07_side_branch_mcp_sanitization_url_rewrite_and_permission_allowlist() {
    use crate::engine::branch::{
        append_branch_scope_to_url, build_branch_context_directive, decide_side_branch_permission,
        prepare_side_branch_mcp_servers,
    };
    use crate::hub::BranchReturnPolicy;

    assert_eq!(
        append_branch_scope_to_url("http://127.0.0.1:4200/mcp/sessions/s1?token=abc", "br_1"),
        "http://127.0.0.1:4200/mcp/sessions/s1/branches/br_1?token=abc"
    );
    assert_eq!(
        append_branch_scope_to_url("http://127.0.0.1:4200/mcp/sessions/s1/", "br_1"),
        "http://127.0.0.1:4200/mcp/sessions/s1/branches/br_1"
    );
    // Idempotent when already branch-scoped
    assert_eq!(
        append_branch_scope_to_url(
            "http://127.0.0.1:4200/mcp/sessions/s1/branches/br_1",
            "br_1"
        ),
        "http://127.0.0.1:4200/mcp/sessions/s1/branches/br_1"
    );

    let servers = vec![
        json!({ "name": "polyglot_plan", "type": "http", "url": "http://127.0.0.1:4100/plan/s1" }),
        json!({ "name": "polyglot_browser", "type": "http", "url": "http://127.0.0.1:4101/mcp" }),
        json!({ "name": "polyglot_computer_use", "type": "http", "url": "http://127.0.0.1:4102/mcp" }),
        json!({ "name": "acme_docs", "type": "http", "url": "https://api.example.com/mcp" }),
        json!({ "name": "polyglot_app", "type": "http", "url": "http://127.0.0.1:4200/mcp/sessions/s1?k=v" }),
    ];

    let policy = crate::config::HostPolicy::polyglot();

    // Read-only branch with HTTP MCP allowed: third-party `/mcp` stays untouched while `polyglot_app` is rewritten.
    let ro_allowed =
        prepare_side_branch_mcp_servers(servers.clone(), "br_ro_1", true, true, &policy);
    assert_eq!(ro_allowed.len(), 2);
    assert_eq!(ro_allowed[0]["name"], "acme_docs");
    assert_eq!(ro_allowed[0]["url"], "https://api.example.com/mcp");
    assert_eq!(ro_allowed[1]["name"], "polyglot_app");
    assert_eq!(
        ro_allowed[1]["url"],
        "http://127.0.0.1:4200/mcp/sessions/s1/branches/br_ro_1?k=v"
    );

    // Provider without HTTP MCP capability: HTTP servers are filtered cleanly.
    let no_http = prepare_side_branch_mcp_servers(servers.clone(), "br_ro_2", true, false, &policy);
    assert!(no_http.is_empty());

    // Worktree writable branch: still strips `polyglot_plan`, keeps `polyglot_browser`, `polyglot_computer_use`, `acme_docs`, and rewritten `polyglot_app`.
    let rw_allowed =
        prepare_side_branch_mcp_servers(servers.clone(), "br_wt_1", false, true, &policy);
    assert_eq!(rw_allowed.len(), 4);
    assert!(!rw_allowed.iter().any(|s| s["name"] == "polyglot_plan"));
    assert_eq!(
        rw_allowed
            .iter()
            .find(|s| s["name"] == "acme_docs")
            .unwrap()["url"],
        "https://api.example.com/mcp"
    );

    // Minimal host policy: zero Polyglot-specific stripping or URL rewriting (SDK-ready decoupling).
    let minimal_policy = crate::config::HostPolicy::minimal();
    let minimal_allowed =
        prepare_side_branch_mcp_servers(servers, "br_min_1", true, true, &minimal_policy);
    assert_eq!(minimal_allowed.len(), 5);
    assert_eq!(
        minimal_allowed
            .iter()
            .find(|s| s["name"] == "polyglot_app")
            .unwrap()["url"],
        "http://127.0.0.1:4200/mcp/sessions/s1?k=v"
    );

    // Permission allowlist: `polyglot_branch_return` & `polyglot_branch_peek` allowed in read-only
    // even when ACP provider reports `kind: "other"` or empty `kind`.
    let make_perm = |title: &str, tool_name: &str, kind: &str| {
        Some(json!({
            "sessionId": "acp-1",
            "toolCall": {
                "toolCallId": "tc-1",
                "title": title,
                "toolName": tool_name,
                "kind": kind,
                "status": "pending"
            },
            "options": [
                { "optionId": "allow_once", "name": "Allow", "kind": "allow_once" }
            ]
        }))
    };

    let ret_ok = decide_side_branch_permission(
        make_perm(
            "Return branch",
            "mcp__polyglot_app__polyglot_branch_return",
            "other",
        ),
        true,
        &policy,
    );
    assert_eq!(ret_ok["outcome"]["outcome"], "selected");

    let peek_ok = decide_side_branch_permission(
        make_perm(
            "Call polyglot_branch_peek",
            "polyglot_app__polyglot_branch_peek",
            "",
        ),
        true,
        &policy,
    );
    assert_eq!(peek_ok["outcome"]["outcome"], "selected");

    let fanout_blocked = decide_side_branch_permission(
        make_perm("Fanout", "polyglot_app__polyglot_branch_fanout", "read"),
        false,
        &policy,
    );
    assert_eq!(fanout_blocked["outcome"]["outcome"], "cancelled");

    let plan_blocked = decide_side_branch_permission(
        make_perm("Update plan", "polyglot_plan__update_plan", "read"),
        false,
        &policy,
    );
    assert_eq!(plan_blocked["outcome"]["outcome"], "cancelled");

    let send_blocked_ro = decide_side_branch_permission(
        make_perm("Send", "polyglot_send_to_session", "other"),
        true,
        &policy,
    );
    assert_eq!(send_blocked_ro["outcome"]["outcome"], "cancelled");

    let edit_blocked_ro =
        decide_side_branch_permission(make_perm("Edit file", "edit_file", "edit"), true, &policy);
    assert_eq!(edit_blocked_ro["outcome"]["outcome"], "cancelled");

    // Read-only Polyglot inspection MCP tools (reported as `kind: "execute"` by agy acp
    // with PascalCase `rawInput.ToolName`) MUST be allowed in read-only side branches!
    for ro_tool in [
        "polyglot_list_nodes",
        "polyglot_list_projects",
        "polyglot_list_worktrees",
        "polyglot_list_sessions",
        "polyglot_read_session",
        "polyglot_search_sessions",
        "polyglot_read_session_diffs",
    ] {
        let req = Some(json!({
            "sessionId": "acp-1",
            "toolCall": {
                "toolCallId": "tc-ro",
                "title": format!("MCP Tool {ro_tool}"),
                "kind": "execute",
                "status": "pending",
                "rawInput": {
                    "ServerName": "polyglot_app",
                    "ToolName": ro_tool,
                    "Arguments": {}
                }
            },
            "options": [
                { "optionId": "allow_once", "name": "Allow once", "kind": "allow_once" },
                { "optionId": "reject_once", "name": "Reject once", "kind": "reject_once" }
            ]
        }));
        let res = decide_side_branch_permission(req, true, &policy);
        assert_eq!(res["outcome"]["outcome"], "selected", "{ro_tool}");
        assert_eq!(res["outcome"]["optionId"], "allow_once", "{ro_tool}");
    }

    // Mutating tool calls in read-only mode MUST select `reject_once` when available
    // (never `outcome: "cancelled"`, which aborts the whole turn!).
    let mutating_with_reject = Some(json!({
        "sessionId": "acp-1",
        "toolCall": {
            "toolCallId": "tc-mut",
            "title": "MCP Tool polyglot_delete_session",
            "kind": "execute",
            "status": "pending",
            "rawInput": { "ToolName": "polyglot_delete_session" }
        },
        "options": [
            { "optionId": "allow_once", "name": "Allow once", "kind": "allow_once" },
            { "optionId": "reject_once", "name": "Reject once", "kind": "reject_once" }
        ]
    }));
    let denied = decide_side_branch_permission(mutating_with_reject, true, &policy);
    assert_eq!(denied["outcome"]["outcome"], "selected");
    assert_eq!(denied["outcome"]["optionId"], "reject_once");

    let directive = build_branch_context_directive(
        "sess-1",
        "br_agy_001",
        BranchReturnPolicy::AgentDecided,
        true,
        &policy,
    );
    assert!(directive.contains("branch_id=\"br_agy_001\""));
    assert!(directive.contains("return_policy=\"agent_decided\""));
    assert!(directive.contains("polyglot_branch_return"));
}

#[test]
// Legacy test complexity (31/25); split during follow-up refactor.
#[allow(clippy::cognitive_complexity)]
fn p0_03_p0_05_p2_01_p2_03_reducer_concurrent_isolation_multi_switch_orphans_and_truncation() {
    use crate::acp::{
        ParsedSessionUpdate, SessionPromptResult, StopReason, TokenUsage, ToolCallStatus,
    };
    use crate::hub::{BranchLandedBy, SideBranchStatus};
    use crate::reducer::{
        entry_branch_id, entry_id_of, entry_is_detached, BranchLandError, SessionState,
        DEFAULT_BRANCH_INLINE_MAX_CHARS,
    };

    assert_eq!(DEFAULT_BRANCH_INLINE_MAX_CHARS, 2_000);

    let mut st = SessionState::new(
        "sess-iso",
        None,
        None,
        "/tmp/acme/demo-app",
        "agy",
        "Isolation Test",
        "2026-12-16T00:00:00Z",
    );
    let _ = st.apply_user_prompt(
        "Hello mainline",
        "2026-12-16T00:00:01Z",
        false,
        None,
        None,
        None,
    );
    let _ = st.apply_update(
        &ParsedSessionUpdate::AgentMessageChunk {
            text: "Main part 1 ".to_string(),
            message_id: None,
            phase: None,
        },
        "2026-12-16T00:00:02Z",
    );

    // Start a concurrent side branch while mainline is streaming.
    let anchor_id = entry_id_of(&st.entries[0]).to_string();
    st.create_side_branch(
        "br_a".to_string(),
        anchor_id.clone(),
        "deepseek".to_string(),
        None,
        None,
        "2026-12-16T00:00:02Z",
    );
    let _ = st.apply_branch_thought_chunk(
        "br_a",
        "deepseek",
        "Thinking on branch",
        "2026-12-16T00:00:03Z",
    );
    let _ = st.apply_branch_tool_call(
        "br_a",
        "deepseek",
        "tc-shared-1",
        "Branch Tool",
        &Some("read".to_string()),
        ToolCallStatus::InProgress,
        &[],
        &[],
        &None,
        &None,
        "2026-12-16T00:00:03Z",
    );
    let _ =
        st.apply_branch_message_chunk("br_a", "deepseek", "Branch reply A", "2026-12-16T00:00:03Z");

    // Mainline continues streaming AFTER side-branch entries were appended at the end of `entries`.
    let _ = st.apply_update(
        &ParsedSessionUpdate::AgentMessageChunk {
            text: "Main part 2".to_string(),
            message_id: None,
            phase: None,
        },
        "2026-12-16T00:00:04Z",
    );
    // Mainline turn settles -> MUST NOT finalize side-branch streaming entries or stamp usage onto them!
    let _ = st.apply_turn_result(
        &SessionPromptResult {
            stop_reason: StopReason::EndTurn,
            usage: Some(TokenUsage {
                input_tokens: Some(10),
                output_tokens: Some(20),
                total_tokens: Some(30),
                thought_tokens: None,
                cached_read_tokens: None,
                cached_write_tokens: None,
            }),
            meta: None,
        },
        "2026-12-16T00:00:05Z",
        Some(1234),
    );

    // Mainline entry received both chunks + usage; branch entries remain open & streaming!
    let main_msg = st
        .entries
        .iter()
        .find(|e| {
            matches!(
                e,
                TranscriptEntry::AssistantMessage {
                    branch_id: None,
                    ..
                }
            )
        })
        .unwrap();
    match main_msg {
        TranscriptEntry::AssistantMessage {
            text,
            is_streaming,
            turn_duration_ms,
            ..
        } => {
            assert_eq!(text, "Main part 1 Main part 2");
            assert!(!is_streaming);
            assert_eq!(*turn_duration_ms, Some(1234));
        }
        _ => unreachable!(),
    }
    let br_msg = st
        .entries
        .iter()
        .find(|e| matches!(e, TranscriptEntry::AssistantMessage { branch_id: Some(b), .. } if b == "br_a"))
        .unwrap();
    match br_msg {
        TranscriptEntry::AssistantMessage {
            text,
            is_streaming,
            turn_usage,
            ..
        } => {
            assert_eq!(text, "Branch reply A");
            assert!(
                *is_streaming,
                "mainline settle must NOT freeze live side branch"
            );
            assert!(turn_usage.is_none());
        }
        _ => unreachable!(),
    }
    let br_tool = st
        .entries
        .iter()
        .find(|e| matches!(e, TranscriptEntry::ToolCall { branch_id: Some(b), .. } if b == "br_a"))
        .unwrap();
    match br_tool {
        TranscriptEntry::ToolCall { status, .. } => {
            assert_eq!(*status, ToolCallStatus::InProgress);
        }
        _ => unreachable!(),
    }
    // Header entry_count counts ONLY active mainline entries (2: user + assistant).
    assert_eq!(st.header.entry_count, 2);

    // Empty branch without explicit summaryText must be rejected.
    st.create_side_branch(
        "br_empty".to_string(),
        anchor_id.clone(),
        "codex".to_string(),
        None,
        None,
        "2026-12-16T00:00:05Z",
    );
    assert_eq!(
        st.try_land_side_branch(
            "br_empty",
            None,
            None,
            false,
            None,
            None,
            None,
            "2026-12-16T00:00:06Z"
        ),
        Err(BranchLandError::EmptyBranch("br_empty".to_string()))
    );

    // Multi-turn short branch must NOT append spurious "…".
    let _ = st.finalize_branch_streaming("br_a", "2026-12-16T00:00:06Z");
    let _ = st.apply_branch_user_prompt("br_a", "Follow up".to_string(), "2026-12-16T00:00:07Z");
    let _ = st.apply_branch_message_chunk(
        "br_a",
        "deepseek",
        "Short turn 2 reply",
        "2026-12-16T00:00:08Z",
    );
    let _ = st.finalize_branch_streaming("br_a", "2026-12-16T00:00:08Z");

    st.create_side_branch(
        "br_b".to_string(),
        anchor_id.clone(),
        "agy".to_string(),
        None,
        None,
        "2026-12-16T00:00:08Z",
    );
    let _ = st.apply_branch_message_chunk("br_b", "agy", "Branch B reply", "2026-12-16T00:00:09Z");
    let _ = st.finalize_branch_streaming("br_b", "2026-12-16T00:00:09Z");

    st.create_side_branch(
        "br_c".to_string(),
        anchor_id.clone(),
        "codex".to_string(),
        None,
        None,
        "2026-12-16T00:00:09Z",
    );
    let _ =
        st.apply_branch_message_chunk("br_c", "codex", "Branch C winner", "2026-12-16T00:00:10Z");
    let _ = st.finalize_branch_streaming("br_c", "2026-12-16T00:00:10Z");

    // Batch-land br_a and br_b together in order.
    let batch = st
        .try_land_side_branches_batch(
            &["br_a".to_string(), "br_b".to_string()],
            &BTreeMap::new(),
            None,
            false,
            Some(BranchLandedBy::User),
            None,
            "2026-12-16T00:00:11Z",
        )
        .expect("batch land");
    assert_eq!(batch.items.len(), 2);
    assert_eq!(batch.items[0].branch_id, "br_a");
    assert_eq!(batch.items[1].branch_id, "br_b");
    assert!(!batch.mutated_existing_mainline);
    // Verify br_a landed text has NO spurious "…"
    let landed_a = st
        .entries
        .iter()
        .find(|e| entry_id_of(e) == batch.items[0].summary_entry_id)
        .unwrap();
    match landed_a {
        TranscriptEntry::AssistantMessage {
            text, landed_by, ..
        } => {
            assert_eq!(text, "Short turn 2 reply");
            assert_eq!(*landed_by, Some(BranchLandedBy::User));
        }
        _ => unreachable!(),
    }

    // Now switch_adopted to br_c when BOTH br_a and br_b are already landed!
    // Must overwrite one entry, detach the OTHER sibling summary entry (ZERO orphans), and bump epoch.
    let sw = st
        .try_land_side_branch(
            "br_c",
            None,
            None,
            true,
            None,
            Some(BranchLandedBy::User),
            None,
            "2026-12-16T00:00:12Z",
        )
        .expect("switch adopted");
    assert!(sw.mutated_existing_mainline);
    assert_eq!(sw.mainline_epoch, 1);
    assert_eq!(st.mainline_epoch, 1);

    let active_main_landed: Vec<&TranscriptEntry> = st
        .entries
        .iter()
        .filter(|e| {
            !entry_is_detached(e)
                && entry_branch_id(e).is_none()
                && matches!(
                    e,
                    TranscriptEntry::AssistantMessage {
                        summary_of_branch_id: Some(_),
                        ..
                    }
                )
        })
        .collect();
    assert_eq!(
        active_main_landed.len(),
        1,
        "exactly one landed mainline summary must remain after multi-sibling switch_adopted"
    );
    match active_main_landed[0] {
        TranscriptEntry::AssistantMessage {
            summary_of_branch_id,
            text,
            ..
        } => {
            assert_eq!(summary_of_branch_id.as_deref(), Some("br_c"));
            assert_eq!(text, "Branch C winner");
        }
        _ => unreachable!(),
    }
    for bid in ["br_a", "br_b"] {
        let b = st
            .side_branches
            .iter()
            .find(|b| b.branch_id == bid)
            .unwrap();
        assert_eq!(b.status, SideBranchStatus::Active);
        assert!(b.summary_entry_id.is_none());
    }
}

#[tokio::test]
async fn p0_01_p0_02_p1_01_p1_02_p1_03_p1_04_p1_09_end_to_end_multi_branch_autonomous_and_handoff()
{
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    struct QaProbeFactory {
        recorded_prompts: Arc<Mutex<Vec<(String, Value)>>>,
        recorded_new_sessions: Arc<Mutex<Vec<(String, Value)>>>,
        recorded_configs: Arc<Mutex<Vec<(String, String, String)>>>,
        recorded_cancels: Arc<Mutex<Vec<String>>>,
        recorded_disposals: Arc<Mutex<Vec<(String, String, String)>>>,
        hold_turn_gate: Arc<tokio::sync::Notify>,
        turn_started_tx: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
    }

    impl AgentTransportFactory for QaProbeFactory {
        fn connect<'a>(
            &'a self,
            manifest: &'a ProviderManifest,
            _workspace_path: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let pid = manifest.id.clone();
            let prompts = self.recorded_prompts.clone();
            let new_sessions = self.recorded_new_sessions.clone();
            let configs = self.recorded_configs.clone();
            let cancels = self.recorded_cancels.clone();
            let disposals = self.recorded_disposals.clone();
            let gate = self.hold_turn_gate.clone();
            let started_tx = self.turn_started_tx.clone();
            Box::pin(async move {
                let (client_r, mut server_w) = tokio::io::duplex(64 * 1024);
                let (mut server_r, client_w) = tokio::io::duplex(64 * 1024);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut server_r);
                    let mut line = String::new();
                    let sid = format!("acp-{pid}-{}", &Uuid::new_v4().simple().to_string()[..6]);
                    loop {
                        line.clear();
                        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        let Ok(msg) = serde_json::from_str::<Value>(line.trim()) else {
                            continue;
                        };
                        let method = msg
                            .get("method")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        let id = msg.get("id").cloned();
                        let params = msg.get("params").cloned().unwrap_or(json!({}));

                        match method.as_str() {
                            "initialize" => {
                                let reply = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentInfo": { "name": pid, "version": "1.0.0" },
                                        "agentCapabilities": {
                                            "mcpCapabilities": { "http": true },
                                            "sessionCapabilities": {
                                                "close": {},
                                                "delete": {},
                                                "systemPrompt": {}
                                            }
                                        }
                                    }
                                });
                                let _ = server_w.write_all(format!("{reply}\n").as_bytes()).await;
                                let _ = server_w.flush().await;
                            }
                            "session/new" => {
                                new_sessions.lock().await.push((pid.clone(), params));
                                let reply = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": sid }
                                });
                                let _ = server_w.write_all(format!("{reply}\n").as_bytes()).await;
                                let _ = server_w.flush().await;
                            }
                            "session/set_config_option" => {
                                let cid = params["configId"].as_str().unwrap_or("").to_string();
                                let val = params["value"].as_str().unwrap_or("").to_string();
                                configs.lock().await.push((pid.clone(), cid, val));
                                let reply = json!({ "jsonrpc": "2.0", "id": id, "result": {} });
                                let _ = server_w.write_all(format!("{reply}\n").as_bytes()).await;
                                let _ = server_w.flush().await;
                            }
                            "session/cancel" => {
                                cancels.lock().await.push(sid.clone());
                            }
                            "session/close" | "session/delete" => {
                                let target_sid =
                                    params["sessionId"].as_str().unwrap_or("").to_string();
                                disposals.lock().await.push((
                                    pid.clone(),
                                    method.clone(),
                                    target_sid,
                                ));
                                let reply = json!({ "jsonrpc": "2.0", "id": id, "result": {} });
                                let _ = server_w.write_all(format!("{reply}\n").as_bytes()).await;
                                let _ = server_w.flush().await;
                            }
                            "session/prompt" => {
                                prompts.lock().await.push((pid.clone(), params.clone()));
                                if pid == "failer" {
                                    let reply = json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "error": { "code": -32000, "message": "upstream failure" }
                                    });
                                    let _ =
                                        server_w.write_all(format!("{reply}\n").as_bytes()).await;
                                    let _ = server_w.flush().await;
                                    continue;
                                }
                                if pid == "slow_agent" {
                                    // Emit a tool_call, an elicitation (must increment suppressedQuestionsCount),
                                    // and an assistant chunk, then pause until gate notifies so test can call
                                    // `land` mid-turn (verifying deferred disposal!) or `cancel`.
                                    let tc = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": sid,
                                            "update": {
                                                "sessionUpdate": "tool_call",
                                                "toolCallId": "tc-br-1",
                                                "title": "polyglot_branch_peek",
                                                "kind": "read",
                                                "status": "completed"
                                            }
                                        }
                                    });
                                    let _ = server_w.write_all(format!("{tc}\n").as_bytes()).await;
                                    let elicit = json!({
                                        "jsonrpc": "2.0",
                                        "id": 7777,
                                        "method": "elicitation/create",
                                        "params": { "message": "Should I proceed?" }
                                    });
                                    let _ =
                                        server_w.write_all(format!("{elicit}\n").as_bytes()).await;
                                    let chunk = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": sid,
                                            "update": {
                                                "sessionUpdate": "agent_message_chunk",
                                                "content": { "type": "text", "text": "Autonomous agent analysis complete" }
                                            }
                                        }
                                    });
                                    let _ =
                                        server_w.write_all(format!("{chunk}\n").as_bytes()).await;
                                    let _ = server_w.flush().await;
                                    if let Some(tx) = started_tx.lock().await.take() {
                                        let _ = tx.send(());
                                    }
                                    gate.notified().await;
                                } else {
                                    let chunk = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": sid,
                                            "update": {
                                                "sessionUpdate": "agent_message_chunk",
                                                "content": { "type": "text", "text": format!("Answer from {pid}") }
                                            }
                                        }
                                    });
                                    let _ =
                                        server_w.write_all(format!("{chunk}\n").as_bytes()).await;
                                    let _ = server_w.flush().await;
                                }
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

    let recorded_prompts = Arc::new(Mutex::new(Vec::new()));
    let recorded_new_sessions = Arc::new(Mutex::new(Vec::new()));
    let recorded_configs = Arc::new(Mutex::new(Vec::new()));
    let recorded_cancels = Arc::new(Mutex::new(Vec::new()));
    let recorded_disposals = Arc::new(Mutex::new(Vec::new()));
    let hold_turn_gate = Arc::new(tokio::sync::Notify::new());
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let factory = Arc::new(QaProbeFactory {
        recorded_prompts: recorded_prompts.clone(),
        recorded_new_sessions: recorded_new_sessions.clone(),
        recorded_configs: recorded_configs.clone(),
        recorded_cancels: recorded_cancels.clone(),
        recorded_disposals: recorded_disposals.clone(),
        hold_turn_gate: hold_turn_gate.clone(),
        turn_started_tx: Arc::new(Mutex::new(Some(started_tx))),
    });

    let cfg = EngineConfig {
        manifests: vec![
            fake_manifest("agy"),
            fake_manifest("deepseek"),
            fake_manifest("slow_agent"),
            fake_manifest("failer"),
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
                "sessionId": "s-qa",
                "agentId": "agy",
                "workspacePath": "/tmp/acme/demo-app",
                "title": "QA Session",
                "mcpServers": [
                    { "name": "polyglot_plan", "type": "http", "url": "http://127.0.0.1:4100/plan/s-qa" },
                    { "name": "polyglot_app", "type": "http", "url": "http://127.0.0.1:4200/mcp/sessions/s-qa" }
                ]
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("c1")).await;

    // Guard check: > 10 targets or missing manifest must fail BEFORE mutating mainline (`#3`)!
    engine
        .handle_envelope(Envelope::new(
            "err-11",
            "session.branch.broadcast",
            now_rfc3339(),
            json!({
                "sessionId": "s-qa",
                "prompt": "Too many targets",
                "targets": [
                    { "agentProfileId": "agy" },
                    { "agentProfileId": "deepseek" },
                    { "agentProfileId": "agy" },
                    { "agentProfileId": "deepseek" },
                    { "agentProfileId": "agy" },
                    { "agentProfileId": "deepseek" },
                    { "agentProfileId": "agy" },
                    { "agentProfileId": "deepseek" },
                    { "agentProfileId": "agy" },
                    { "agentProfileId": "deepseek" },
                    { "agentProfileId": "agy" }
                ]
            }),
        ))
        .await;
    let e11 = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("err-11")).await;
    assert_eq!(e11.message_type, "error");
    assert_eq!(e11.payload["code"], "invalid_payload");

    engine
        .handle_envelope(Envelope::new(
            "err-missing",
            "session.branch.broadcast",
            now_rfc3339(),
            json!({
                "sessionId": "s-qa",
                "prompt": "Unknown provider",
                "targets": [{ "agentProfileId": "nonexistent-provider" }]
            }),
        ))
        .await;
    let em = next_matching(&mut rx, |e| {
        e.correlation_id.as_deref() == Some("err-missing")
    })
    .await;
    assert_eq!(em.message_type, "error");
    assert_eq!(em.payload["code"], "provider_not_found");
    assert!(
        engine
            .inner
            .sessions
            .lock()
            .await
            .get("s-qa")
            .unwrap()
            .state
            .entries
            .is_empty(),
        "rejected broadcast must NOT append orphan mainline prompt"
    );

    // 1. Run mainline Turn 1 so `sess.live` is hot and synced!
    engine
        .handle_envelope(Envelope::new(
            "p1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-qa", "prompt": "Mainline turn 1" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.delta"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter()
                    .any(|o| o["op"] == "status_update" && o["status"] == "idle")
            })
    })
    .await;

    // 2. Broadcast to `agy` (with configOverrides) + `deepseek` and batch-land BOTH!
    engine
        .handle_envelope(Envelope::new(
            "bc1",
            "session.branch.broadcast",
            now_rfc3339(),
            json!({
                "sessionId": "s-qa",
                "prompt": "Compare dual perspectives",
                "targets": [
                    {
                        "agentProfileId": "agy",
                        "configOverrides": { "model": "gemini-4-neon" }
                    },
                    { "agentProfileId": "deepseek" }
                ]
            }),
        ))
        .await;
    let bc_res = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.broadcast.result"
            && e.correlation_id.as_deref() == Some("bc1")
    })
    .await;
    let br_agy = bc_res.payload["branches"][0]["branchId"]
        .as_str()
        .unwrap()
        .to_string();
    let br_ds = bc_res.payload["branches"][1]["branchId"]
        .as_str()
        .unwrap()
        .to_string();

    for _ in 0..80 {
        let ready = {
            let map = engine.inner.sessions.lock().await;
            let s = map.get("s-qa").unwrap();
            !s.active_branch_turns.contains(&br_agy) && !s.active_branch_turns.contains(&br_ds)
        };
        if ready {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Verify per-target configOverride was applied and side branch got rewritten MCP URL without polyglot_plan.
    assert!(
        recorded_configs
            .lock()
            .await
            .iter()
            .any(|(p, k, v)| p == "agy" && k == "model" && v == "gemini-4-neon"),
        "expected per-target configOverrides to be applied"
    );
    {
        let ns = recorded_new_sessions.lock().await;
        let ds_new = ns
            .iter()
            .find(|(p, _)| p == "deepseek")
            .expect("deepseek session/new");
        let mcps = ds_new.1["mcpServers"].as_array().unwrap();
        assert_eq!(mcps.len(), 1);
        assert_eq!(mcps[0]["name"], "polyglot_app");
        assert!(
            mcps[0]["url"]
                .as_str()
                .unwrap()
                .ends_with(&format!("/branches/{br_ds}")),
            "expected branch-scoped MCP URL, got: {}",
            mcps[0]["url"]
        );
    }

    // Verify `peek` returns active `summaryPreview` + `turnStatus` + `messageCount` BEFORE landing (P1-16).
    engine
        .handle_envelope(Envelope::new(
            "peek-active",
            "session.branch.peek",
            now_rfc3339(),
            json!({ "sessionId": "s-qa", "branchId": br_agy }),
        ))
        .await;
    let peek_active = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.peek.result"
            && e.correlation_id.as_deref() == Some("peek-active")
    })
    .await;
    let ds_summary = peek_active.payload["siblingSummaries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["branchId"] == br_ds)
        .expect("deepseek sibling summary");
    assert_eq!(ds_summary["summaryPreview"], "Answer from deepseek");
    assert_eq!(ds_summary["turnStatus"], "idle");
    assert_eq!(ds_summary["messageCount"], 1);

    // Atomic batch land BOTH branches!
    engine
        .handle_envelope(Envelope::new(
            "lb1",
            "session.branch.land_batch",
            now_rfc3339(),
            json!({
                "sessionId": "s-qa",
                "branchIds": [br_agy, br_ds],
                "switchAdopted": false,
                "disposeUpstream": true,
                "landedBy": "user"
            }),
        ))
        .await;
    let lb_res = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.land_batch.result"
            && e.correlation_id.as_deref() == Some("lb1")
    })
    .await;
    assert_eq!(lb_res.payload["items"].as_array().unwrap().len(), 2);

    // 3. P0-01 verification: send Turn 2 on the HOT mainline connection -> MUST inject broadcast
    //    prompt + BOTH landed branch replies via `<polyglot_handoff_context>`!
    engine
        .handle_envelope(Envelope::new(
            "p2",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-qa", "prompt": "Synthesize both answers" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.delta"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter()
                    .any(|o| o["op"] == "status_update" && o["status"] == "idle")
            })
    })
    .await;
    {
        let prompts = recorded_prompts.lock().await;
        let last_main = prompts
            .iter()
            .rev()
            .find(|(p, val)| {
                p == "agy"
                    && val["prompt"][0]["text"]
                        .as_str()
                        .is_some_and(|t| t.contains("Synthesize both answers"))
            })
            .expect("hot mainline turn 2 prompt");
        let text = last_main.1["prompt"][0]["text"].as_str().unwrap();
        assert!(
            text.contains("Compare dual perspectives")
                && text.contains("Answer from agy")
                && text.contains("Answer from deepseek"),
            "hot mainline turn must receive broadcast prompt + both landed replies, got:\n{text}"
        );
    }

    // 4. P1-01 verification: `autoLand: true` on failing provider MUST NOT auto-land error text onto main!
    let main_entries_before_fail = engine
        .inner
        .sessions
        .lock()
        .await
        .get("s-qa")
        .unwrap()
        .state
        .header
        .entry_count;
    let anchor_id = {
        let map = engine.inner.sessions.lock().await;
        crate::reducer::entry_id_of(&map.get("s-qa").unwrap().state.entries[0]).to_string()
    };
    engine
        .handle_envelope(Envelope::new(
            "bc-fail",
            "session.branch.broadcast",
            now_rfc3339(),
            json!({
                "sessionId": "s-qa",
                "prompt": "Trigger error",
                "anchorEntryId": anchor_id,
                "targets": [{ "agentProfileId": "failer" }],
                "autoLand": true
            }),
        ))
        .await;
    let fail_res = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.broadcast.result"
            && e.correlation_id.as_deref() == Some("bc-fail")
    })
    .await;
    let br_fail = fail_res.payload["branches"][0]["branchId"]
        .as_str()
        .unwrap()
        .to_string();
    for _ in 0..80 {
        let done = !engine
            .inner
            .sessions
            .lock()
            .await
            .get("s-qa")
            .unwrap()
            .active_branch_turns
            .contains(&br_fail);
        if done {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    {
        let map = engine.inner.sessions.lock().await;
        let s = map.get("s-qa").unwrap();
        assert_eq!(
            s.state.header.entry_count, main_entries_before_fail,
            "failed autoLand turn must NOT land error text onto mainline"
        );
        let fb = s
            .state
            .side_branches
            .iter()
            .find(|b| b.branch_id == br_fail)
            .unwrap();
        assert_eq!(fb.status, SideBranchStatus::Active);
        assert_eq!(fb.turn_status, Some(crate::hub::BranchTurnStatus::Error));
    }

    // 5. P0-02 + P1-03 + P1-04 verification: autonomous mid-turn `land` defers upstream disposal
    //    until turn finishes, ToolCall & suppressedQuestionsCount are recorded, and busy send is rejected!
    engine
        .handle_envelope(Envelope::new(
            "bc-slow",
            "session.branch.broadcast",
            now_rfc3339(),
            json!({
                "sessionId": "s-qa",
                "prompt": "Analyze autonomously",
                "anchorEntryId": anchor_id,
                "targets": [{ "agentProfileId": "slow_agent" }],
                "returnPolicy": "agent_decided",
                "autoLand": false
            }),
        ))
        .await;
    let slow_res = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.broadcast.result"
            && e.correlation_id.as_deref() == Some("bc-slow")
    })
    .await;
    let br_slow = slow_res.payload["branches"][0]["branchId"]
        .as_str()
        .unwrap()
        .to_string();

    // Wait until `slow_agent` has entered `session/prompt`, emitted ToolCall + Elicitation + chunk.
    tokio::time::timeout(Duration::from_secs(3), started_rx)
        .await
        .expect("slow_agent prompt started")
        .expect("oneshot ok");

    // Concurrent send on busy branch must fail cleanly with `branch_busy`.
    engine
        .handle_envelope(Envelope::new(
            "busy-send",
            "session.branch.send",
            now_rfc3339(),
            json!({ "sessionId": "s-qa", "branchId": br_slow, "prompt": "race" }),
        ))
        .await;
    let busy_err = next_matching(&mut rx, |e| {
        e.correlation_id.as_deref() == Some("busy-send")
    })
    .await;
    assert_eq!(busy_err.message_type, "error");
    assert_eq!(busy_err.payload["code"], "branch_busy");

    // Call `land` MID-TURN (simulating `polyglot_branch_return` MCP tool call) -> MUST defer disposal!
    engine
        .handle_envelope(Envelope::new(
            "mid-land",
            "session.branch.land",
            now_rfc3339(),
            json!({
                "sessionId": "s-qa",
                "branchId": br_slow,
                "summaryText": "Autonomous conclusion from agent",
                "disposeUpstream": true,
                "landedBy": "agent"
            }),
        ))
        .await;
    let mid_land = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.land.result"
            && e.correlation_id.as_deref() == Some("mid-land")
    })
    .await;
    assert_eq!(mid_land.payload["disposalDeferred"], true);
    assert_eq!(mid_land.payload["disposedUpstream"], false);
    // Upstream must NOT be disposed yet while turn is still active!
    assert!(
        !recorded_disposals
            .lock()
            .await
            .iter()
            .any(|(p, _, _)| p == "slow_agent"),
        "mid-turn land must NOT kill upstream before prompt finishes"
    );

    // Unblock `slow_agent` turn -> deferred disposal must execute automatically!
    hold_turn_gate.notify_one();
    let disposed_ev = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.disposed" && e.payload["branchId"] == br_slow
    })
    .await;
    assert_eq!(disposed_ev.payload["closedUpstream"], true);
    assert_eq!(disposed_ev.payload["deleteOutcome"], "deleted");

    {
        let map = engine.inner.sessions.lock().await;
        let s = map.get("s-qa").unwrap();
        let sb = s
            .state
            .side_branches
            .iter()
            .find(|b| b.branch_id == br_slow)
            .unwrap();
        assert_eq!(sb.suppressed_questions_count, 1);
        assert_eq!(sb.landed_by, Some(crate::hub::BranchLandedBy::Agent));
        assert!(s.state.entries.iter().any(|e| matches!(
            e,
            TranscriptEntry::ToolCall { branch_id: Some(b), tool_call_id, .. }
                if b == &br_slow && tool_call_id == "tc-br-1"
        )));
    }

    // 6. P1-02 + P1-11 verification: cold branch follow-up slices strictly at anchor (NEVER leaks
    //    post-anchor mainline turns!), prepends staleness hint, and `session.search` honors `scope`.
    engine
        .handle_envelope(Envelope::new(
            "cold-fu",
            "session.branch.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-qa",
                "branchId": br_slow,
                "prompt": "Cold follow-up check"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("cold-fu")).await;
    // Wait briefly for `slow_agent` prompt #2 to arrive (it won't block because we notify gate).
    hold_turn_gate.notify_one();
    for _ in 0..80 {
        let saw_fu = recorded_prompts.lock().await.iter().any(|(p, val)| {
            p == "slow_agent"
                && val["prompt"][0]["text"]
                    .as_str()
                    .is_some_and(|t| t.contains("Cold follow-up check"))
        });
        if saw_fu {
            break;
        }
        hold_turn_gate.notify_one();
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    {
        let prompts = recorded_prompts.lock().await;
        let fu = prompts
            .iter()
            .rev()
            .find(|(p, val)| {
                p == "slow_agent"
                    && val["prompt"][0]["text"]
                        .as_str()
                        .is_some_and(|t| t.contains("Cold follow-up check"))
            })
            .expect("cold follow-up prompt");
        let text = fu.1["prompt"][0]["text"].as_str().unwrap();
        assert!(
            text.contains("mainline +") && text.contains("turns since fork"),
            "expected staleness hint on follow-up, got:\n{text}"
        );
        assert!(
            !text.contains("Synthesize both answers"),
            "cold reconnect MUST NOT leak post-anchor mainline turns, got:\n{text}"
        );
    }

    // Search scope test: "Autonomous agent analysis" exists ONLY in `br_slow`, NOT on mainline.
    engine
        .handle_envelope(Envelope::new(
            "srch-main",
            "session.search",
            now_rfc3339(),
            json!({ "query": "Autonomous agent analysis", "scope": "mainline" }),
        ))
        .await;
    let sm = next_matching(&mut rx, |e| {
        e.message_type == "session.search.result"
            && e.correlation_id.as_deref() == Some("srch-main")
    })
    .await;
    assert!(sm.payload["hits"].as_array().unwrap().is_empty());

    engine
        .handle_envelope(Envelope::new(
            "srch-br",
            "session.search",
            now_rfc3339(),
            json!({ "query": "Autonomous agent analysis", "scope": "branch", "branchId": br_slow }),
        ))
        .await;
    let sb_hits = next_matching(&mut rx, |e| {
        e.message_type == "session.search.result" && e.correlation_id.as_deref() == Some("srch-br")
    })
    .await;
    assert!(!sb_hits.payload["hits"].as_array().unwrap().is_empty());

    // Cancel an active branch cleanly (`session.branch.cancel`) and verify `shutdown()` cleans up.
    engine
        .handle_envelope(Envelope::new(
            "cancel-br",
            "session.branch.cancel",
            now_rfc3339(),
            json!({ "sessionId": "s-qa", "branchId": br_slow }),
        ))
        .await;
    let cancel_ack = next_matching(&mut rx, |e| {
        e.correlation_id.as_deref() == Some("cancel-br")
    })
    .await;
    assert_eq!(cancel_ack.message_type, "ack");
    assert_eq!(cancel_ack.payload["detail"], "branch_cancelled");

    engine.shutdown().await;
    assert!(
        engine
            .inner
            .sessions
            .lock()
            .await
            .get("s-qa")
            .unwrap()
            .live_branches
            .is_empty(),
        "shutdown must drain all live_branches"
    );
}

#[tokio::test]
async fn p1_06_p1_08_dispose_targets_latest_active_handle_and_undo_invalidates_post_reset_handles()
{
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    struct DisposalHandleProbeFactory {
        deleted_sids: Arc<Mutex<Vec<String>>>,
    }

    impl AgentTransportFactory for DisposalHandleProbeFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _workspace_path: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let deleted = self.deleted_sids.clone();
            Box::pin(async move {
                let (client_r, mut server_w) = tokio::io::duplex(64 * 1024);
                let (mut server_r, client_w) = tokio::io::duplex(64 * 1024);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut server_r);
                    let mut line = String::new();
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
                        let params = msg.get("params").cloned().unwrap_or(json!({}));
                        let reply = match method {
                            "initialize" => json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "protocolVersion": 1,
                                    "agentInfo": { "name": "codex", "version": "1.0.0" },
                                    "agentCapabilities": {
                                        "sessionCapabilities": { "close": {}, "delete": {} }
                                    }
                                }
                            }),
                            "session/new" => json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "sessionId": "acp-main-live" }
                            }),
                            "session/delete" => {
                                if let Some(s) = params["sessionId"].as_str() {
                                    deleted.lock().await.push(s.to_string());
                                }
                                json!({ "jsonrpc": "2.0", "id": id, "result": {} })
                            }
                            "session/prompt" => {
                                let chunk = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "acp-main-live",
                                        "update": {
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": "ok" }
                                        }
                                    }
                                });
                                let _ = server_w.write_all(format!("{chunk}\n").as_bytes()).await;
                                json!({ "jsonrpc": "2.0", "id": id, "result": { "stopReason": "end_turn" } })
                            }
                            _ => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
                        };
                        let _ = server_w.write_all(format!("{reply}\n").as_bytes()).await;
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

    let deleted_sids = Arc::new(Mutex::new(Vec::new()));
    let factory = Arc::new(DisposalHandleProbeFactory {
        deleted_sids: deleted_sids.clone(),
    });
    let cfg = EngineConfig {
        manifests: vec![fake_manifest("codex")],
        coalesce_window_ms: 1,
        ..EngineConfig::default()
    };
    let engine = AcpdEngine::with_transport_factory(cfg, factory)
        .await
        .unwrap();
    let mut rx = engine.inner.outbound_tx.subscribe();

    // Hydrate with an old disposed handle FIRST and a newer active handle SECOND for `br-reconn`.
    engine
        .handle_envelope(Envelope::new(
            "h1",
            "session.hydrate",
            now_rfc3339(),
            json!({
                "sessionId": "s-h",
                "agentId": "codex",
                "workspacePath": "/tmp/acme/demo-app",
                "title": "Handle Test",
                "entries": [
                    { "type": "user_prompt", "id": "u1", "timestamp": "2026-12-16T00:00:00Z", "text": "a" },
                    { "type": "assistant_message", "id": "a1", "timestamp": "2026-12-16T00:00:01Z", "text": "b", "isStreaming": false }
                ],
                "branchHandles": [
                    {
                        "branchId": "br-reconn",
                        "agentProfileId": "codex",
                        "mainlineEpoch": 0,
                        "acpSessionId": "old-stale-sid",
                        "syncedEntryCount": 1,
                        "status": "disposed"
                    },
                    {
                        "branchId": "br-reconn",
                        "agentProfileId": "codex",
                        "mainlineEpoch": 0,
                        "acpSessionId": "latest-active-sid",
                        "syncedEntryCount": 2,
                        "status": "active"
                    }
                ]
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("h1")).await;

    // Bring mainline live so fallback disposal routes over live `codex` client.
    engine
        .handle_envelope(Envelope::new(
            "p1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-h", "prompt": "hi" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.delta"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter()
                    .any(|o| o["op"] == "status_update" && o["status"] == "idle")
            })
    })
    .await;

    // P1-06: Dispose `br-reconn` -> MUST delete `latest-active-sid`, NOT `old-stale-sid`!
    engine
        .handle_envelope(Envelope::new(
            "d1",
            "session.branch.dispose",
            now_rfc3339(),
            json!({
                "sessionId": "s-h",
                "branchId": "br-reconn",
                "agentProfileId": "codex",
                "reason": "landed"
            }),
        ))
        .await;
    let d_ev = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.disposed" && e.correlation_id.as_deref() == Some("d1")
    })
    .await;
    assert_eq!(d_ev.payload["acpSessionId"], "latest-active-sid");
    assert_eq!(deleted_sids.lock().await.as_slice(), ["latest-active-sid"]);

    // P1-08: Reset mainline to `u1`, send a post-reset prompt (creating hot live + epoch 1 affinity),
    // then `undo_reset` -> MUST disconnect `sess.live` and invalidate epoch 1 affinity!
    engine
        .handle_envelope(Envelope::new(
            "r1",
            "session.mainline.reset",
            now_rfc3339(),
            json!({ "sessionId": "s-h", "anchorEntryId": "u1" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.mainline.reset.result"
            && e.correlation_id.as_deref() == Some("r1")
    })
    .await;

    engine
        .handle_envelope(Envelope::new(
            "p2",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-h", "prompt": "post-reset turn" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.delta"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter()
                    .any(|o| o["op"] == "status_update" && o["status"] == "idle")
            })
    })
    .await;
    assert!(engine
        .inner
        .sessions
        .lock()
        .await
        .get("s-h")
        .unwrap()
        .live
        .is_some());

    engine
        .handle_envelope(Envelope::new(
            "u1",
            "session.mainline.undo_reset",
            now_rfc3339(),
            json!({ "sessionId": "s-h" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("u1")).await;

    let map = engine.inner.sessions.lock().await;
    let sess = map.get("s-h").unwrap();
    assert!(
        sess.live.is_none(),
        "undo_reset must disconnect post-reset live handle"
    );
    assert_eq!(sess.state.mainline_epoch, 2);
    assert!(
        sess.provider_affinities.values().all(|a| a.invalidated),
        "undo_reset must invalidate post-reset provider affinities"
    );
}

#[tokio::test]
async fn verifier_fixes_mid_turn_branch_land_handoff_and_whitespace_anchor_dedup() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    struct MidTurnFactory {
        recorded_prompts: Arc<Mutex<Vec<(String, String)>>>,
        main_gate: Arc<tokio::sync::Notify>,
        main_started_tx: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
    }

    impl AgentTransportFactory for MidTurnFactory {
        fn connect<'a>(
            &'a self,
            manifest: &'a ProviderManifest,
            _workspace_path: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let pid = manifest.id.clone();
            let prompts = self.recorded_prompts.clone();
            let gate = self.main_gate.clone();
            let started_tx = self.main_started_tx.clone();
            Box::pin(async move {
                let (client_r, mut server_w) = tokio::io::duplex(64 * 1024);
                let (mut server_r, client_w) = tokio::io::duplex(64 * 1024);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut server_r);
                    let mut line = String::new();
                    let sid = format!("acp-{pid}-{}", &Uuid::new_v4().simple().to_string()[..6]);
                    let mut turn = 0usize;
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
                        let params = msg.get("params").cloned().unwrap_or(json!({}));
                        match method {
                            "initialize" => {
                                let reply = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentInfo": { "name": pid, "version": "1.0.0" },
                                        "agentCapabilities": {
                                            "sessionCapabilities": { "close": {} }
                                        }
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
                                turn += 1;
                                let text = params["prompt"][0]["text"]
                                    .as_str()
                                    .unwrap_or("")
                                    .to_string();
                                prompts.lock().await.push((pid.clone(), text.clone()));
                                if pid == "agy" && turn == 1 {
                                    if let Some(tx) = started_tx.lock().await.take() {
                                        let _ = tx.send(());
                                    }
                                    gate.notified().await;
                                }
                                let chunk = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": sid,
                                        "update": {
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": format!("{pid} reply #{turn}") }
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

    let recorded_prompts = Arc::new(Mutex::new(Vec::new()));
    let main_gate = Arc::new(tokio::sync::Notify::new());
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let factory = Arc::new(MidTurnFactory {
        recorded_prompts: recorded_prompts.clone(),
        main_gate: main_gate.clone(),
        main_started_tx: Arc::new(Mutex::new(Some(started_tx))),
    });
    let cfg = EngineConfig {
        manifests: vec![fake_manifest("agy"), fake_manifest("deepseek")],
        coalesce_window_ms: 1,
        ..EngineConfig::default()
    };
    let engine = AcpdEngine::with_transport_factory(cfg, factory)
        .await
        .unwrap();
    let mut rx = engine.inner.outbound_tx.subscribe();

    engine
        .handle_envelope(Envelope::new(
            "h1",
            "session.hydrate",
            now_rfc3339(),
            json!({
                "sessionId": "s-mid",
                "agentId": "agy",
                "workspacePath": "/tmp/acme/demo-app",
                "title": "Mid Turn Land Test",
                "entries": [
                    { "type": "user_prompt", "id": "u0", "timestamp": "2026-12-16T00:00:00Z", "text": "Initial anchor" },
                    { "type": "assistant_message", "id": "bmsg1", "timestamp": "2026-12-16T00:00:01Z", "text": "Mid-turn branch insight", "isStreaming": false, "agentId": "deepseek", "branchId": "br_mid" }
                ],
                "sideBranches": [
                    {
                        "branchId": "br_mid",
                        "anchorEntryId": "u0",
                        "agentProfileId": "deepseek",
                        "status": "active",
                        "mainlineEpoch": 0,
                        "createdAt": "2026-12-16T00:00:00Z"
                    }
                ]
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("h1")).await;

    // 1. Start hot mainline Turn 1 and pause it mid-flight.
    engine
        .handle_envelope(Envelope::new(
            "p1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-mid", "prompt": "Mainline turn 1" }),
        ))
        .await;
    tokio::time::timeout(Duration::from_secs(3), started_rx)
        .await
        .expect("mainline turn 1 started")
        .expect("oneshot ok");

    // 2. While mainline Turn 1 is actively running, land `br_mid` onto `main`!
    engine
        .handle_envelope(Envelope::new(
            "land-mid",
            "session.branch.land",
            now_rfc3339(),
            json!({
                "sessionId": "s-mid",
                "branchId": "br_mid",
                "disposeUpstream": false
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.land.result"
            && e.correlation_id.as_deref() == Some("land-mid")
    })
    .await;

    // 3. Let mainline Turn 1 complete -> `live_synced_up_to_entry_id` advances, yet `br_mid`'s
    //    landed entry must still be queued in `unseen_mainline_entry_ids` for Turn 2!
    main_gate.notify_one();
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.delta"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter()
                    .any(|o| o["op"] == "status_update" && o["status"] == "idle")
            })
    })
    .await;

    // 4. Send hot mainline Turn 2 -> MUST receive "Mid-turn branch insight" via handoff delta!
    engine
        .handle_envelope(Envelope::new(
            "p2",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-mid", "prompt": "Mainline turn 2" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.delta"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter()
                    .any(|o| o["op"] == "status_update" && o["status"] == "idle")
            })
    })
    .await;

    // 5. Send hot mainline Turn 3 -> MUST NOT double-inject "Mid-turn branch insight"!
    engine
        .handle_envelope(Envelope::new(
            "p3",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": "s-mid", "prompt": "Mainline turn 3" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.delta"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter()
                    .any(|o| o["op"] == "status_update" && o["status"] == "idle")
            })
    })
    .await;

    {
        let prompts = recorded_prompts.lock().await;
        let t2 = prompts
            .iter()
            .find(|(p, t)| p == "agy" && t.contains("Mainline turn 2"))
            .expect("turn 2 prompt");
        assert!(
            t2.1.contains("Mid-turn branch insight"),
            "hot mainline turn 2 must receive branch landed during turn 1, got:\n{}",
            t2.1
        );
        let t3 = prompts
            .iter()
            .find(|(p, t)| p == "agy" && t.contains("Mainline turn 3"))
            .expect("turn 3 prompt");
        assert!(
            !t3.1.contains("Mid-turn branch insight"),
            "hot mainline turn 3 must not double-inject already-delivered branch, got:\n{}",
            t3.1
        );
    }

    // 6. Finding #3: whitespace-only `anchorEntryId` must NOT echo the newly appended broadcast
    //    prompt inside `<polyglot_handoff_context>`!
    engine
        .handle_envelope(Envelope::new(
            "bc-ws",
            "session.branch.broadcast",
            now_rfc3339(),
            json!({
                "sessionId": "s-mid",
                "prompt": "Unique whitespace anchor prompt",
                "anchorEntryId": "   ",
                "targets": [{ "agentProfileId": "deepseek" }]
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.broadcast.result"
            && e.correlation_id.as_deref() == Some("bc-ws")
    })
    .await;
    for _ in 0..80 {
        if recorded_prompts
            .lock()
            .await
            .iter()
            .any(|(p, _)| p == "deepseek")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let ds_prompt = recorded_prompts
        .lock()
        .await
        .iter()
        .find(|(p, _)| p == "deepseek")
        .expect("deepseek branch prompt")
        .1
        .clone();
    assert_eq!(
        ds_prompt.matches("Unique whitespace anchor prompt").count(),
        1,
        "whitespace-only anchorEntryId must not echo newly created prompt in handoff:\n{ds_prompt}"
    );

    engine.shutdown().await;
}

#[test]
// Legacy test complexity (30/25); split during follow-up refactor.
#[allow(clippy::cognitive_complexity)]
fn v2_01_09_converged_merge_groups_and_two_mode_branch_guidance() {
    use crate::engine::branch::build_branch_context_directive;
    use crate::hub::{BranchLandedBy, BranchReturnPolicy, SideBranchStatus, TranscriptDeltaOp};
    use crate::reducer::{entry_id_of, SessionState};

    let host_policy = crate::config::HostPolicy::polyglot();
    // #9: Both `Manual` and legacy `AgentDecided` (`auto_land == false`) inject unified
    // side-branch identity + `polyglot_branch_peek` + `polyglot_branch_return` guidance.
    for policy in [BranchReturnPolicy::Manual, BranchReturnPolicy::AgentDecided] {
        let dir = build_branch_context_directive("sess-v2", "br-v2-1", policy, true, &host_policy);
        assert!(dir.contains("session_id=\"sess-v2\""), "{dir}");
        assert!(dir.contains("branch_id=\"br-v2-1\""), "{dir}");
        assert!(dir.contains("polyglot_branch_peek"), "{dir}");
        assert!(dir.contains("polyglot_branch_return"), "{dir}");
        assert!(
            dir.contains("autonomously"),
            "side branch policy {policy:?} must permit autonomous landing: {dir}"
        );
    }
    let direct_dir = build_branch_context_directive(
        "sess-v2",
        "br-direct",
        BranchReturnPolicy::Direct,
        true,
        &host_policy,
    );
    assert!(direct_dir.contains("do not call `polyglot_branch_return` redundantly"));

    // #1: Additive sequential landing converges siblings at the same anchor onto ONE mergeGroupId
    // and back-stamps the previously landed sibling (emitting EntryUpdate + SideBranchesReplace).
    let mut st = SessionState::new(
        "s-mg",
        None,
        None,
        "/tmp/acme/demo-app",
        "agy",
        "Merge Group Test",
        "2026-12-17T00:00:00Z",
    );
    let (anchor_id, _) =
        st.append_broadcast_anchor_prompt("Compare caching", "2026-12-17T00:00:01Z");
    for (bid, aid, reply) in [
        ("br_1", "agy", "Option A from Antigravity"),
        ("br_2", "deepseek", "Option B from DeepSeek"),
        ("br_3", "codex", "Option C from Codex"),
    ] {
        st.create_side_branch(
            bid.to_string(),
            anchor_id.clone(),
            aid.to_string(),
            None,
            None,
            "2026-12-17T00:00:02Z",
        );
        let _ = st.apply_branch_message_chunk(bid, aid, reply, "2026-12-17T00:00:03Z");
        let _ = st.finalize_branch_streaming(bid, "2026-12-17T00:00:03Z");
    }

    // #13: stamp_branch_turn_telemetry updates the latest branch AssistantMessage and emits EntryUpdate.
    let tele_ops = st.stamp_branch_turn_telemetry(
        "br_1",
        Some(crate::acp::TokenUsage {
            input_tokens: Some(120),
            output_tokens: Some(80),
            total_tokens: Some(200),
            cached_read_tokens: None,
            cached_write_tokens: None,
            thought_tokens: None,
        }),
        Some(432),
        Some("gemini-4-neon".to_string()),
        Some("Gemini 4 Neon".to_string()),
        "2026-12-17T00:00:03Z",
    );
    assert!(
        matches!(
            tele_ops.as_slice(),
            [TranscriptDeltaOp::EntryUpdate {
                entry: TranscriptEntry::AssistantMessage {
                    model_id: Some(mid),
                    model_label: Some(mlabel),
                    turn_duration_ms: Some(432),
                    turn_usage: Some(u),
                    ..
                },
                ..
            }] if mid == "gemini-4-neon"
                && mlabel == "Gemini 4 Neon"
                && u.total_tokens == Some(200)
        ),
        "stamp_branch_turn_telemetry must emit EntryUpdate with full telemetry parity: {tele_ops:?}"
    );

    // First single land -> no mergeGroupId yet.
    let land1 = st
        .try_land_side_branch(
            "br_1",
            None,
            None,
            false,
            None,
            Some(BranchLandedBy::User),
            None,
            "2026-12-17T00:00:04Z",
        )
        .expect("land1");
    assert_eq!(land1.merge_group_id, None);
    assert_eq!(st.side_branches[0].merge_group_id, None);

    // Second additive sibling land -> mints ONE shared mergeGroupId, back-stamps br_1's entry & record!
    let land2 = st
        .try_land_side_branch(
            "br_2",
            None,
            None,
            false,
            None,
            Some(BranchLandedBy::User),
            None,
            "2026-12-17T00:00:05Z",
        )
        .expect("land2");
    let shared_mg = land2
        .merge_group_id
        .clone()
        .expect("2+ siblings must mint a shared mergeGroupId");
    assert!(shared_mg.starts_with("mg_"));
    assert_eq!(
        st.side_branches[0].merge_group_id.as_deref(),
        Some(shared_mg.as_str())
    );
    assert_eq!(
        st.side_branches[1].merge_group_id.as_deref(),
        Some(shared_mg.as_str())
    );
    assert!(
        land2.ops.iter().any(|op| matches!(
            op,
            TranscriptDeltaOp::EntryUpdate {
                entry_id,
                entry: TranscriptEntry::AssistantMessage {
                    merge_group_id: Some(mg),
                    ..
                },
            } if entry_id == &land1.summary_entry_id && mg == &shared_mg
        )),
        "additive sibling land must emit EntryUpdate back-stamping first sibling's mergeGroupId"
    );
    assert!(land2
        .ops
        .iter()
        .any(|op| matches!(op, TranscriptDeltaOp::SideBranchesReplace { .. })));

    // Third additive sibling land -> reuses the EXACT same mergeGroupId!
    let land3 = st
        .try_land_side_branch(
            "br_3",
            None,
            None,
            false,
            None,
            Some(BranchLandedBy::User),
            None,
            "2026-12-17T00:00:06Z",
        )
        .expect("land3");
    assert_eq!(land3.merge_group_id.as_deref(), Some(shared_mg.as_str()));
    for eid in [
        &land1.summary_entry_id,
        &land2.summary_entry_id,
        &land3.summary_entry_id,
    ] {
        let entry = st.entries.iter().find(|e| entry_id_of(e) == eid).unwrap();
        match entry {
            TranscriptEntry::AssistantMessage { merge_group_id, .. } => {
                assert_eq!(merge_group_id.as_deref(), Some(shared_mg.as_str()));
            }
            _ => unreachable!(),
        }
    }

    // Batch land on a fresh anchor stamps ONE shared mergeGroupId across both items.
    let (anchor2, _) =
        st.append_broadcast_anchor_prompt("Second comparison", "2026-12-17T00:00:10Z");
    for (bid, aid) in [("br_b1", "agy"), ("br_b2", "deepseek")] {
        st.create_side_branch(
            bid.to_string(),
            anchor2.clone(),
            aid.to_string(),
            None,
            None,
            "2026-12-17T00:00:11Z",
        );
        let _ = st.apply_branch_message_chunk(bid, aid, "Batch reply", "2026-12-17T00:00:12Z");
        let _ = st.finalize_branch_streaming(bid, "2026-12-17T00:00:12Z");
    }
    let batch = st
        .try_land_side_branches_batch(
            &["br_b1".to_string(), "br_b2".to_string()],
            &BTreeMap::new(),
            None,
            false,
            Some(BranchLandedBy::User),
            None,
            "2026-12-17T00:00:13Z",
        )
        .expect("batch land");
    let batch_mg = batch
        .merge_group_id
        .clone()
        .expect("batch land of 2 siblings must return shared mergeGroupId");
    assert_ne!(batch_mg, shared_mg);
    for item in &batch.items {
        let br = st
            .side_branches
            .iter()
            .find(|b| b.branch_id == item.branch_id)
            .unwrap();
        assert_eq!(br.status, SideBranchStatus::Landed);
        assert_eq!(br.merge_group_id.as_deref(), Some(batch_mg.as_str()));
        let entry = st
            .entries
            .iter()
            .find(|e| entry_id_of(e) == item.summary_entry_id)
            .unwrap();
        match entry {
            TranscriptEntry::AssistantMessage { merge_group_id, .. } => {
                assert_eq!(merge_group_id.as_deref(), Some(batch_mg.as_str()));
            }
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn v2_14_15_16_reset_dangling_landed_revert_noop_guard_closed_interval_and_first_turn_guard()
{
    use crate::hub::{BranchLandedBy, SideBranchStatus};
    use crate::reducer::entry_is_detached;

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-v2-reset".to_string(),
            manifests: vec![fake_manifest("agy"), fake_manifest("deepseek")],
            coalesce_window_ms: 0,
            ..EngineConfig::default()
        },
        Arc::new(ProcessTransportFactory),
    )
    .await
    .unwrap();
    let mut rx = engine.inner.outbound_tx.subscribe();

    // Hydrate a session where:
    // - u1 -> a1 (Turn 1)
    // - br_u1_a & br_u1_b are anchored at u1 and landed AFTER u1 as land_1, land_2 (sharing mg_u1)
    // - u2 -> a2 (Turn 2) with br_u2 anchored at u2
    engine
        .handle_envelope(Envelope::new(
            "h-reset",
            "session.hydrate",
            now_rfc3339(),
            json!({
                "sessionId": "s-v2-reset",
                "agentId": "agy",
                "workspacePath": "/tmp/acme/demo-app",
                "title": "V2 Reset Tests",
                "mainlineEpoch": 0,
                "providerAffinities": {
                    "agy": {
                        "acpSessionId": "acp-main-0",
                        "syncedEntryCount": 6,
                        "mainlineEpoch": 0
                    }
                },
                "entries": [
                    { "type": "user_prompt", "id": "u1", "timestamp": "2026-12-17T00:00:01Z", "text": "Turn 1" },
                    { "type": "assistant_message", "id": "a1", "timestamp": "2026-12-17T00:00:02Z", "text": "Answer 1", "isStreaming": false, "agentId": "agy" },
                    { "type": "user_prompt", "id": "u2", "timestamp": "2026-12-17T00:00:03Z", "text": "Turn 2" },
                    { "type": "assistant_message", "id": "land_1", "timestamp": "2026-12-17T00:00:04Z", "text": "Branch A landed", "isStreaming": false, "agentId": "agy", "summaryOfBranchId": "br_u1_a", "landedBy": "user", "mergeGroupId": "mg_u1" },
                    { "type": "assistant_message", "id": "land_2", "timestamp": "2026-12-17T00:00:05Z", "text": "Branch B landed", "isStreaming": false, "agentId": "deepseek", "summaryOfBranchId": "br_u1_b", "landedBy": "user", "mergeGroupId": "mg_u1" },
                    { "type": "assistant_message", "id": "a2", "timestamp": "2026-12-17T00:00:06Z", "text": "Answer 2", "isStreaming": false, "agentId": "agy" },
                    { "type": "assistant_message", "id": "b_u2_msg", "timestamp": "2026-12-17T00:00:07Z", "text": "Sub-branch on u2", "isStreaming": false, "agentId": "deepseek", "branchId": "br_u2" }
                ],
                "sideBranches": [
                    {
                        "branchId": "br_u1_a",
                        "anchorEntryId": "u1",
                        "agentProfileId": "agy",
                        "status": "landed",
                        "mainlineEpoch": 0,
                        "summaryEntryId": "land_1",
                        "mergeGroupId": "mg_u1",
                        "landedBy": "user",
                        "createdAt": "2026-12-17T00:00:01Z"
                    },
                    {
                        "branchId": "br_u1_b",
                        "anchorEntryId": "u1",
                        "agentProfileId": "deepseek",
                        "status": "landed",
                        "mainlineEpoch": 0,
                        "summaryEntryId": "land_2",
                        "mergeGroupId": "mg_u1",
                        "landedBy": "user",
                        "createdAt": "2026-12-17T00:00:01Z"
                    },
                    {
                        "branchId": "br_u2",
                        "anchorEntryId": "u2",
                        "agentProfileId": "deepseek",
                        "status": "active",
                        "mainlineEpoch": 0,
                        "createdAt": "2026-12-17T00:00:03Z"
                    }
                ]
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("h-reset")).await;

    // 1. #16 First-turn guard: resetting U_1 with includeAnchor=true MUST reject with `cannot_reset_first_turn`.
    engine
        .handle_envelope(Envelope::new(
            "r-first",
            "session.mainline.reset",
            now_rfc3339(),
            json!({
                "sessionId": "s-v2-reset",
                "anchorEntryId": "u1",
                "includeAnchor": true
            }),
        ))
        .await;
    let err_first =
        next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("r-first")).await;
    assert_eq!(err_first.message_type, "error");
    assert_eq!(err_first.payload["code"], "cannot_reset_first_turn");

    // 2. #15 Tail no-op guard BEFORE any real reset: resetting at tail a2 (includeAnchor=false)
    //    must return noOp=true, keep epoch=0, and keep provider affinities valid!
    engine
        .handle_envelope(Envelope::new(
            "r-noop-0",
            "session.mainline.reset",
            now_rfc3339(),
            json!({
                "sessionId": "s-v2-reset",
                "anchorEntryId": "a2",
                "includeAnchor": false
            }),
        ))
        .await;
    let noop0 = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("r-noop-0")).await;
    assert_eq!(noop0.message_type, "session.mainline.reset.result");
    assert_eq!(noop0.payload["noOp"], true);
    assert_eq!(noop0.payload["previousEpoch"], 0);
    assert_eq!(noop0.payload["mainlineEpoch"], 0);
    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get("s-v2-reset").unwrap();
        assert!(!sess.provider_affinities["agy"].invalidated);
        assert!(sess.state.last_reset_undo.is_none());
    }

    // 3. #16 Closed-interval [u2, end] reset + #14 dangling landed pointer revert:
    //    Resetting u2 with includeAnchor=true detaches u2, land_1, land_2, a2, b_u2_msg, and br_u2;
    //    surviving br_u1_a & br_u1_b revert from Landed -> Active with cleared pointers!
    engine
        .handle_envelope(Envelope::new(
            "r-u2",
            "session.mainline.reset",
            now_rfc3339(),
            json!({
                "sessionId": "s-v2-reset",
                "anchorEntryId": "u2",
                "includeAnchor": true
            }),
        ))
        .await;
    let mut saw_delta_unlanded = false;
    let mut reset_res = None;
    for _ in 0..10 {
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("recv event")
            .unwrap();
        if ev.message_type == "session.delta" {
            if let Some(ops) = ev.payload["ops"].as_array() {
                for op in ops {
                    if op["op"] == "mainline_reset" {
                        let ul = op["unlandedBranchIds"]
                            .as_array()
                            .cloned()
                            .unwrap_or_default();
                        assert_eq!(ul, vec![json!("br_u1_a"), json!("br_u1_b")]);
                        saw_delta_unlanded = true;
                    }
                }
            }
        }
        if ev.message_type == "session.mainline.reset.result"
            && ev.correlation_id.as_deref() == Some("r-u2")
        {
            reset_res = Some(ev);
            break;
        }
    }
    assert!(
        saw_delta_unlanded,
        "MainlineReset delta must carry unlandedBranchIds"
    );
    let r_u2 = reset_res.expect("reset result");
    assert_eq!(r_u2.payload["mainlineEpoch"], 1);
    assert_ne!(r_u2.payload["noOp"], true);
    let detached_entries: Vec<String> =
        serde_json::from_value(r_u2.payload["detachedEntryIds"].clone()).unwrap();
    assert!(detached_entries.contains(&"u2".to_string()));
    assert!(detached_entries.contains(&"land_1".to_string()));
    assert!(detached_entries.contains(&"land_2".to_string()));
    assert!(detached_entries.contains(&"a2".to_string()));
    assert!(detached_entries.contains(&"b_u2_msg".to_string()));
    assert!(!detached_entries.contains(&"u1".to_string()));
    assert!(!detached_entries.contains(&"a1".to_string()));
    assert_eq!(r_u2.payload["detachedBranchIds"], json!(["br_u2"]));
    assert_eq!(
        r_u2.payload["unlandedBranchIds"],
        json!(["br_u1_a", "br_u1_b"])
    );

    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get("s-v2-reset").unwrap();
        for bid in ["br_u1_a", "br_u1_b"] {
            let br = sess
                .state
                .side_branches
                .iter()
                .find(|b| b.branch_id == bid)
                .unwrap();
            assert_eq!(br.status, SideBranchStatus::Active);
            assert_eq!(br.summary_entry_id, None);
            assert_eq!(br.landed_by, None);
            assert_eq!(br.merge_group_id, None);
        }
        let br_u2 = sess
            .state
            .side_branches
            .iter()
            .find(|b| b.branch_id == "br_u2")
            .unwrap();
        assert_eq!(br_u2.status, SideBranchStatus::Detached);
    }

    // 4. #15 Tail no-op reset AFTER a real reset MUST NOT overwrite `last_reset_undo` or bump epoch!
    engine
        .handle_envelope(Envelope::new(
            "r-noop-1",
            "session.mainline.reset",
            now_rfc3339(),
            json!({
                "sessionId": "s-v2-reset",
                "anchorEntryId": "a1",
                "includeAnchor": false
            }),
        ))
        .await;
    let noop1 = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("r-noop-1")).await;
    assert_eq!(noop1.message_type, "session.mainline.reset.result");
    assert_eq!(noop1.payload["noOp"], true);
    assert_eq!(noop1.payload["previousEpoch"], 1);
    assert_eq!(noop1.payload["mainlineEpoch"], 1);

    // 5. Undo reset MUST still work (preserved across no-op!) and losslessly restore br_u1_a, br_u1_b
    //    back to Landed + summaryEntryId + mergeGroupId + landedBy, plus u2/a2/br_u2!
    engine
        .handle_envelope(Envelope::new(
            "u-restore",
            "session.mainline.undo_reset",
            now_rfc3339(),
            json!({ "sessionId": "s-v2-reset" }),
        ))
        .await;
    let undo_ack = next_matching(&mut rx, |e| {
        e.correlation_id.as_deref() == Some("u-restore")
    })
    .await;
    assert_eq!(undo_ack.payload["ok"], true);
    assert_eq!(undo_ack.payload["session"]["mainlineEpoch"], 2);

    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get("s-v2-reset").unwrap();
        assert!(sess.state.entries.iter().all(|e| !entry_is_detached(e)));
        let br_a = sess
            .state
            .side_branches
            .iter()
            .find(|b| b.branch_id == "br_u1_a")
            .unwrap();
        assert_eq!(br_a.status, SideBranchStatus::Landed);
        assert_eq!(br_a.summary_entry_id.as_deref(), Some("land_1"));
        assert_eq!(br_a.merge_group_id.as_deref(), Some("mg_u1"));
        assert_eq!(br_a.landed_by, Some(BranchLandedBy::User));

        let br_b = sess
            .state
            .side_branches
            .iter()
            .find(|b| b.branch_id == "br_u1_b")
            .unwrap();
        assert_eq!(br_b.status, SideBranchStatus::Landed);
        assert_eq!(br_b.summary_entry_id.as_deref(), Some("land_2"));
        assert_eq!(br_b.merge_group_id.as_deref(), Some("mg_u1"));
        assert_eq!(br_b.landed_by, Some(BranchLandedBy::User));

        let br_u2 = sess
            .state
            .side_branches
            .iter()
            .find(|b| b.branch_id == "br_u2")
            .unwrap();
        assert_eq!(br_u2.status, SideBranchStatus::Active);
    }

    engine.shutdown().await;
}

#[tokio::test]
async fn v2_01_03_12_13_broadcast_10_targets_auto_land_convergence_telemetry_and_summarization() {
    use crate::reducer::entry_id_of;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    type RpcLog = Arc<Mutex<Vec<(String, String, Option<String>)>>>;

    #[derive(Clone)]
    struct V2Behavior {
        stall_summary: Arc<std::sync::atomic::AtomicBool>,
        rpc_log: RpcLog,
    }

    struct V2Factory {
        behavior: V2Behavior,
    }

    impl AgentTransportFactory for V2Factory {
        fn connect<'a>(
            &'a self,
            manifest: &'a ProviderManifest,
            _cwd: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let pid = manifest.id.clone();
            let behavior = self.behavior.clone();
            Box::pin(async move {
                let (client_r, mut server_w) = tokio::io::duplex(128 * 1024);
                let (mut server_r, client_w) = tokio::io::duplex(128 * 1024);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut server_r);
                    let mut line = String::new();
                    let mut session_seq = 0u32;
                    let mut turn_seq = 0u32;
                    let mut current_model = if pid == "agy" {
                        "gemini-4-neon".to_string()
                    } else {
                        "deepseek-reasoner".to_string()
                    };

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
                        let method = msg
                            .get("method")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        let id = msg.get("id").cloned();
                        let param_sid = msg
                            .get("params")
                            .and_then(|p| p.get("sessionId"))
                            .and_then(Value::as_str)
                            .map(str::to_string);

                        behavior.rpc_log.lock().await.push((
                            pid.clone(),
                            method.clone(),
                            param_sid.clone(),
                        ));

                        match method.as_str() {
                            "initialize" => {
                                let caps = if pid == "agy" {
                                    json!({ "close": {}, "delete": {}, "fork": {} })
                                } else {
                                    json!({ "close": {}, "delete": {} })
                                };
                                let reply = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentInfo": { "name": pid, "version": "1.0.0" },
                                        "agentCapabilities": { "sessionCapabilities": caps }
                                    }
                                });
                                let _ = server_w.write_all(format!("{reply}\n").as_bytes()).await;
                                let _ = server_w.flush().await;
                            }
                            "session/new" => {
                                session_seq += 1;
                                let sid = format!("acp-{pid}-{session_seq}");
                                let reply = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "sessionId": sid,
                                        "configOptions": [
                                            {
                                                "id": "model",
                                                "name": "Model",
                                                "category": "model",
                                                "currentValue": current_model,
                                                "options": [
                                                    { "value": "gemini-4-neon", "name": "Gemini 4 Neon" },
                                                    { "value": "claude-sonnet-4-6", "name": "Claude Sonnet 4.6" },
                                                    { "value": "deepseek-reasoner", "name": "DeepSeek R1" }
                                                ]
                                            }
                                        ]
                                    }
                                });
                                let _ = server_w.write_all(format!("{reply}\n").as_bytes()).await;
                                let _ = server_w.flush().await;
                            }
                            "session/set_config_option" => {
                                if msg["params"]["configId"] == "model" {
                                    if let Some(v) = msg["params"]["value"].as_str() {
                                        current_model = v.to_string();
                                    }
                                }
                                let reply = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "configOptions": [
                                            {
                                                "id": "model",
                                                "name": "Model",
                                                "category": "model",
                                                "currentValue": current_model,
                                                "options": [
                                                    { "value": "gemini-4-neon", "name": "Gemini 4 Neon" },
                                                    { "value": "claude-sonnet-4-6", "name": "Claude Sonnet 4.6" },
                                                    { "value": "deepseek-reasoner", "name": "DeepSeek R1" }
                                                ]
                                            }
                                        ]
                                    }
                                });
                                let _ = server_w.write_all(format!("{reply}\n").as_bytes()).await;
                                let _ = server_w.flush().await;
                            }
                            "session/fork" => {
                                session_seq += 1;
                                let forked_sid = format!("fork-{pid}-{session_seq}");
                                let reply = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": forked_sid }
                                });
                                let _ = server_w.write_all(format!("{reply}\n").as_bytes()).await;
                                let _ = server_w.flush().await;
                            }
                            "session/prompt" => {
                                turn_seq += 1;
                                let sid = param_sid.unwrap_or_else(|| format!("acp-{pid}-1"));
                                let prompt_text =
                                    msg["params"]["prompt"][0]["text"].as_str().unwrap_or("");
                                let is_summary_prompt =
                                    prompt_text.contains("1–2 concise, natural sentences");

                                if is_summary_prompt
                                    && behavior
                                        .stall_summary
                                        .load(std::sync::atomic::Ordering::Relaxed)
                                {
                                    // Stall past test timeout (120ms) to verify graceful verbatim fallback.
                                    tokio::time::sleep(Duration::from_millis(600)).await;
                                    continue;
                                }

                                let reply_text = if sid.starts_with("fork-") {
                                    "Natural fork summary in own voice for acme/demo-app."
                                        .to_string()
                                } else if is_summary_prompt {
                                    "Natural ephemeral summary in own voice for acme/demo-app."
                                        .to_string()
                                } else if prompt_text.contains("MAKE_OVERSIZED") {
                                    "Verbose finding sentence. ".repeat(110)
                                } else {
                                    format!("Reply #{turn_seq} from {pid} ({current_model})")
                                };

                                // Emit usage_update + agent_message_chunk on the target sessionId.
                                let usage_notif = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": sid,
                                        "update": {
                                            "sessionUpdate": "usage_update",
                                            "used": 1024,
                                            "size": 128000,
                                            "_meta": {
                                                "turnUsage": {
                                                    "inputTokens": 320,
                                                    "outputTokens": 180,
                                                    "totalTokens": 500
                                                }
                                            }
                                        }
                                    }
                                });
                                let _ = server_w
                                    .write_all(format!("{usage_notif}\n").as_bytes())
                                    .await;

                                let chunk = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": sid,
                                        "update": {
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": reply_text }
                                        }
                                    }
                                });
                                let _ = server_w.write_all(format!("{chunk}\n").as_bytes()).await;
                                let _ = server_w.flush().await;

                                let done = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "stopReason": "end_turn",
                                        "usage": {
                                            "inputTokens": 320,
                                            "outputTokens": 180,
                                            "totalTokens": 500
                                        }
                                    }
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

    let behavior = V2Behavior {
        stall_summary: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        rpc_log: Arc::new(Mutex::new(Vec::new())),
    };
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-v2-e2e".to_string(),
            manifests: vec![fake_manifest("agy"), fake_manifest("deepseek")],
            coalesce_window_ms: 1,
            ..EngineConfig::default()
        },
        Arc::new(V2Factory {
            behavior: behavior.clone(),
        }),
    )
    .await
    .unwrap();
    let mut rx = engine.inner.outbound_tx.subscribe();

    engine
        .handle_envelope(Envelope::new(
            "c-v2",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": "s-v2",
                "agentId": "agy",
                "workspacePath": "/tmp/acme/demo-app",
                "title": "V2 Integration"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("c-v2")).await;

    // 1. #3 + #1: 10-target `autoLand: true` broadcast succeeds and converges ALL 10 replies onto ONE mergeGroupId!
    let ten_targets: Vec<Value> = (0..10)
        .map(|i| {
            if i % 2 == 0 {
                json!({
                    "agentProfileId": "agy",
                    "configOverrides": { "model": "claude-sonnet-4-6" }
                })
            } else {
                json!({ "agentProfileId": "deepseek" })
            }
        })
        .collect();
    engine
        .handle_envelope(Envelope::new(
            "bc-10",
            "session.branch.broadcast",
            now_rfc3339(),
            json!({
                "sessionId": "s-v2",
                "prompt": "Compare across 10 slots",
                "targets": ten_targets,
                "autoLand": true,
                "returnPolicy": "direct"
            }),
        ))
        .await;
    let bc10_res = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.broadcast.result"
            && e.correlation_id.as_deref() == Some("bc-10")
    })
    .await;
    assert_eq!(bc10_res.payload["branches"].as_array().unwrap().len(), 10);

    // Wait for all 10 branches to auto-land.
    for _ in 0..120 {
        let landed_count = {
            let map = engine.inner.sessions.lock().await;
            map.get("s-v2")
                .unwrap()
                .state
                .side_branches
                .iter()
                .filter(|b| b.status == SideBranchStatus::Landed)
                .count()
        };
        if landed_count == 10 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get("s-v2").unwrap();
        let landed_branches: Vec<&SideBranchRecord> = sess
            .state
            .side_branches
            .iter()
            .filter(|b| b.status == SideBranchStatus::Landed)
            .collect();
        assert_eq!(landed_branches.len(), 10);
        let first_mg = landed_branches[0]
            .merge_group_id
            .clone()
            .expect("multi-target auto_land must assign shared mergeGroupId");
        assert!(landed_branches
            .iter()
            .all(|b| b.merge_group_id.as_deref() == Some(first_mg.as_str())));

        // Verify #13 telemetry on branch entries + model_label carried to mainline landed entries!
        let branch_msgs: Vec<&TranscriptEntry> = sess
            .state
            .entries
            .iter()
            .filter(|e| {
                matches!(
                    e,
                    TranscriptEntry::AssistantMessage {
                        branch_id: Some(_),
                        ..
                    }
                )
            })
            .collect();
        assert_eq!(branch_msgs.len(), 10);
        for msg in branch_msgs {
            if let TranscriptEntry::AssistantMessage {
                agent_id,
                model_label,
                turn_usage,
                turn_duration_ms,
                ..
            } = msg
            {
                assert!(turn_usage.is_some(), "branch turn_usage must be stamped");
                assert!(
                    turn_duration_ms.is_some(),
                    "branch turn_duration_ms must be stamped"
                );
                if agent_id.as_deref() == Some("agy") {
                    assert_eq!(model_label.as_deref(), Some("Claude Sonnet 4.6"));
                } else {
                    assert_eq!(model_label.as_deref(), Some("DeepSeek R1"));
                }
            }
        }
        let mainline_landed: Vec<&TranscriptEntry> = sess
            .state
            .entries
            .iter()
            .filter(|e| {
                matches!(
                    e,
                    TranscriptEntry::AssistantMessage {
                        branch_id: None,
                        summary_of_branch_id: Some(_),
                        ..
                    }
                )
            })
            .collect();
        assert_eq!(mainline_landed.len(), 10);
        for entry in mainline_landed {
            if let TranscriptEntry::AssistantMessage {
                merge_group_id,
                model_label,
                ..
            } = entry
            {
                assert_eq!(merge_group_id.as_deref(), Some(first_mg.as_str()));
                assert!(
                    model_label.is_some(),
                    "landed mainline entry preserves model_label"
                );
            }
        }
    }

    // 2. #12 Path A (native session/fork): launch manual `agy` branch, do Turn 2 follow-up,
    //    then land without explicit summaryText -> must fork, prompt, immediately close+delete
    //    fork, leave parent branch unpolluted, and return summarized=true!
    engine
        .handle_envelope(Envelope::new(
            "bc-manual",
            "session.branch.broadcast",
            now_rfc3339(),
            json!({
                "sessionId": "s-v2",
                "prompt": "Explore design options",
                "targets": [
                    {
                        "agentProfileId": "agy",
                        "configOverrides": { "model": "gemini-4-neon" }
                    },
                    {
                        "agentProfileId": "deepseek"
                    }
                ],
                "autoLand": false,
                "returnPolicy": "manual"
            }),
        ))
        .await;
    let bc_m = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.broadcast.result"
            && e.correlation_id.as_deref() == Some("bc-manual")
    })
    .await;
    let agy_br = bc_m.payload["branches"][0]["branchId"]
        .as_str()
        .unwrap()
        .to_string();
    let ds_br = bc_m.payload["branches"][1]["branchId"]
        .as_str()
        .unwrap()
        .to_string();

    // Wait for both manual branches to finish Turn 1.
    for _ in 0..80 {
        let ready = {
            let map = engine.inner.sessions.lock().await;
            let sess = map.get("s-v2").unwrap();
            [&agy_br, &ds_br].iter().all(|bid| {
                !sess.active_branch_turns.contains(*bid)
                    && sess.state.entries.iter().any(|e| {
                        matches!(
                            e,
                            TranscriptEntry::AssistantMessage {
                                branch_id: Some(b),
                                is_streaming: false,
                                ..
                            } if b == *bid
                        )
                    })
            })
        };
        if ready {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Send Turn 2 follow-up on `agy_br` (makes it multi-turn -> eligible for Path A fork summary)
    // and oversized Turn 2 follow-up on `ds_br` (DeepSeek lacks fork -> eligible for Path B ephemeral summary).
    engine
        .handle_envelope(Envelope::new(
            "send-agy",
            "session.branch.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-v2",
                "branchId": agy_br,
                "prompt": "Refine option A details"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("send-agy")).await;

    engine
        .handle_envelope(Envelope::new(
            "send-ds",
            "session.branch.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-v2",
                "branchId": ds_br,
                "prompt": "MAKE_OVERSIZED deep dive"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("send-ds")).await;

    // Wait for Turn 2 to finish on both branches.
    for _ in 0..80 {
        let ready = {
            let map = engine.inner.sessions.lock().await;
            let sess = map.get("s-v2").unwrap();
            [&agy_br, &ds_br].iter().all(|bid| {
                !sess.active_branch_turns.contains(*bid)
                    && sess
                        .state
                        .entries
                        .iter()
                        .filter(|e| {
                            matches!(
                                e,
                                TranscriptEntry::AssistantMessage {
                                    branch_id: Some(b),
                                    is_streaming: false,
                                    ..
                                } if b == *bid
                            )
                        })
                        .count()
                        >= 2
            })
        };
        if ready {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Verify Turn 2 follow-up also stamped telemetry (`#13`) on `agy_br`.
    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get("s-v2").unwrap();
        let agy_turns: Vec<&TranscriptEntry> = sess
            .state
            .entries
            .iter()
            .filter(|e| {
                matches!(
                    e,
                    TranscriptEntry::AssistantMessage {
                        branch_id: Some(b),
                        ..
                    } if b == &agy_br
                )
            })
            .collect();
        assert_eq!(agy_turns.len(), 2);
        if let TranscriptEntry::AssistantMessage {
            turn_usage,
            turn_duration_ms,
            model_label,
            ..
        } = agy_turns[1]
        {
            assert!(turn_usage.is_some());
            assert!(turn_duration_ms.is_some());
            assert_eq!(model_label.as_deref(), Some("Gemini 4 Neon"));
        }
    }

    behavior.rpc_log.lock().await.clear();

    // Land `agy_br` -> Path A native `session/fork` summarization!
    engine
        .handle_envelope(Envelope::new(
            "land-agy",
            "session.branch.land",
            now_rfc3339(),
            json!({
                "sessionId": "s-v2",
                "branchId": agy_br,
                "disposeUpstream": false
            }),
        ))
        .await;
    let land_agy = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.land.result"
            && e.correlation_id.as_deref() == Some("land-agy")
    })
    .await;
    assert_eq!(land_agy.payload["summarized"], true);
    assert_eq!(land_agy.payload["directInserted"], false);
    let agy_land_eid = land_agy.payload["summaryEntryId"]
        .as_str()
        .unwrap()
        .to_string();

    // Verify forked session was closed AND deleted, and parent branch transcript was NOT polluted!
    {
        let log = behavior.rpc_log.lock().await.clone();
        assert!(
            log.iter()
                .any(|(p, m, _)| p == "agy" && m == "session/fork"),
            "Path A must call session/fork: {log:?}"
        );
        assert!(
            log.iter().any(|(p, m, sid)| {
                p == "agy"
                    && m == "session/close"
                    && sid.as_deref().is_some_and(|s| s.starts_with("fork-"))
            }),
            "Path A must immediately close temporary forked session: {log:?}"
        );
        assert!(
            log.iter().any(|(p, m, sid)| {
                p == "agy"
                    && m == "session/delete"
                    && sid.as_deref().is_some_and(|s| s.starts_with("fork-"))
            }),
            "Path A must immediately delete temporary forked session: {log:?}"
        );

        let map = engine.inner.sessions.lock().await;
        let sess = map.get("s-v2").unwrap();
        let agy_branch_msgs: Vec<&TranscriptEntry> = sess
            .state
            .entries
            .iter()
            .filter(|e| {
                matches!(
                    e,
                    TranscriptEntry::AssistantMessage {
                        branch_id: Some(b),
                        ..
                    } if b == &agy_br
                )
            })
            .collect();
        assert_eq!(
            agy_branch_msgs.len(),
            2,
            "temporary fork summary must NEVER pollute parent branch transcript"
        );
        let landed_entry = sess
            .state
            .entries
            .iter()
            .find(|e| entry_id_of(e) == agy_land_eid)
            .unwrap();
        if let TranscriptEntry::AssistantMessage { text, .. } = landed_entry {
            assert_eq!(text, "Natural fork summary in own voice for acme/demo-app.");
        }
    }

    // 3. #12 Path B (ephemeral session/new fallback): land `ds_br` (DeepSeek lacks `fork`!).
    //    Also tests additive #1 convergence with already-landed `agy_br` at the same anchor!
    behavior.rpc_log.lock().await.clear();
    engine
        .handle_envelope(Envelope::new(
            "land-ds",
            "session.branch.land",
            now_rfc3339(),
            json!({
                "sessionId": "s-v2",
                "branchId": ds_br,
                "disposeUpstream": true
            }),
        ))
        .await;
    let land_ds = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.land.result"
            && e.correlation_id.as_deref() == Some("land-ds")
    })
    .await;
    assert_eq!(land_ds.payload["summarized"], true);
    assert!(
        land_ds.payload["mergeGroupId"].as_str().is_some(),
        "landing ds_br alongside already-landed agy_br must converge onto shared mergeGroupId"
    );
    let ds_land_eid = land_ds.payload["summaryEntryId"]
        .as_str()
        .unwrap()
        .to_string();
    {
        let log = behavior.rpc_log.lock().await.clone();
        assert!(
            !log.iter()
                .any(|(p, m, _)| p == "deepseek" && m == "session/fork"),
            "DeepSeek lacks fork and must use Path B ephemeral session/new"
        );
        assert!(
            log.iter()
                .any(|(p, m, _)| p == "deepseek" && m == "session/new"),
            "Path B must spawn ephemeral session/new: {log:?}"
        );
        let map = engine.inner.sessions.lock().await;
        let sess = map.get("s-v2").unwrap();
        let landed_entry = sess
            .state
            .entries
            .iter()
            .find(|e| entry_id_of(e) == ds_land_eid)
            .unwrap();
        if let TranscriptEntry::AssistantMessage { text, .. } = landed_entry {
            assert_eq!(
                text,
                "Natural ephemeral summary in own voice for acme/demo-app."
            );
        }
    }

    // 4. #12 Graceful timeout degradation: force summary prompt to stall past 120ms timeout ->
    //    must cleanly fall back to folded verbatim (summarized=false) without failing land!
    engine.set_summary_timeouts_for_test(120, 120);
    behavior
        .stall_summary
        .store(true, std::sync::atomic::Ordering::Relaxed);

    // Send a Turn 3 follow-up on `agy_br` (which is still hot because disposeUpstream was false!)
    engine
        .handle_envelope(Envelope::new(
            "send-agy-3",
            "session.branch.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-v2",
                "branchId": agy_br,
                "prompt": "MAKE_OVERSIZED timeout fallback check"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.correlation_id.as_deref() == Some("send-agy-3")
    })
    .await;
    for _ in 0..80 {
        let ready = {
            let map = engine.inner.sessions.lock().await;
            let sess = map.get("s-v2").unwrap();
            !sess.active_branch_turns.contains(&agy_br)
                && sess
                    .state
                    .entries
                    .iter()
                    .filter(|e| {
                        matches!(
                            e,
                            TranscriptEntry::AssistantMessage {
                                branch_id: Some(b),
                                is_streaming: false,
                                ..
                            } if b == &agy_br
                        )
                    })
                    .count()
                    >= 3
        };
        if ready {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    engine
        .handle_envelope(Envelope::new(
            "land-timeout",
            "session.branch.land",
            now_rfc3339(),
            json!({
                "sessionId": "s-v2",
                "branchId": agy_br,
                "disposeUpstream": true
            }),
        ))
        .await;
    let land_to = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.land.result"
            && e.correlation_id.as_deref() == Some("land-timeout")
    })
    .await;
    assert!(
        !land_to
            .payload
            .get("summarized")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        "timed-out summarization must gracefully degrade with summarized=false"
    );
    assert_eq!(land_to.payload["directInserted"], false);
    assert_eq!(land_to.payload["replacedExisting"], true);
    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get("s-v2").unwrap();
        let entry = sess
            .state
            .entries
            .iter()
            .find(|e| entry_id_of(e) == agy_land_eid)
            .unwrap();
        if let TranscriptEntry::AssistantMessage { text, .. } = entry {
            assert!(
                text.contains("Verbose finding sentence.") && text.ends_with('…'),
                "timeout degradation must fall back to cleanly truncated verbatim text, got: {text}"
            );
        }
    }

    engine.shutdown().await;
}

#[tokio::test]
async fn v2_12_land_batch_parallel_summarization_and_skip_summarization_flag() {
    use crate::reducer::entry_id_of;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    struct EphemeralSummaryFactory {
        summary_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl AgentTransportFactory for EphemeralSummaryFactory {
        fn connect<'a>(
            &'a self,
            manifest: &'a ProviderManifest,
            _cwd: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let pid = manifest.id.clone();
            let calls = self.summary_calls.clone();
            Box::pin(async move {
                let (client_r, mut server_w) = tokio::io::duplex(64 * 1024);
                let (mut server_r, client_w) = tokio::io::duplex(64 * 1024);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut server_r);
                    let mut line = String::new();
                    let sid = format!("eph-{pid}-1");
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let Ok(msg) = serde_json::from_str::<Value>(line.trim()) else {
                            line.clear();
                            continue;
                        };
                        line.clear();
                        let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
                        let id = msg.get("id").cloned();
                        match method {
                            "initialize" => {
                                let reply = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": { "sessionCapabilities": { "close": {}, "delete": {} } }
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
                                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                let chunk = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": sid,
                                        "update": {
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": format!("Concise {pid} batch summary.") }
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

    let summary_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-batch-sum".to_string(),
            manifests: vec![fake_manifest("agy"), fake_manifest("deepseek")],
            coalesce_window_ms: 0,
            ..EngineConfig::default()
        },
        Arc::new(EphemeralSummaryFactory {
            summary_calls: summary_calls.clone(),
        }),
    )
    .await
    .unwrap();
    let mut rx = engine.inner.outbound_tx.subscribe();

    engine
        .handle_envelope(Envelope::new(
            "h-bs",
            "session.hydrate",
            now_rfc3339(),
            json!({
                "sessionId": "s-bs",
                "agentId": "agy",
                "workspacePath": "/tmp/acme/demo-app",
                "title": "Batch Summary Test",
                "entries": [
                    { "type": "user_prompt", "id": "u1", "timestamp": "2026-12-17T00:00:00Z", "text": "Analyze" },
                    { "type": "assistant_message", "id": "a1_1", "timestamp": "2026-12-17T00:00:01Z", "text": "Turn 1 A", "isStreaming": false, "agentId": "agy", "branchId": "br_a" },
                    { "type": "assistant_message", "id": "a1_2", "timestamp": "2026-12-17T00:00:02Z", "text": "Turn 2 A", "isStreaming": false, "agentId": "agy", "branchId": "br_a" },
                    { "type": "assistant_message", "id": "b1_1", "timestamp": "2026-12-17T00:00:03Z", "text": "Turn 1 B", "isStreaming": false, "agentId": "deepseek", "branchId": "br_b" },
                    { "type": "assistant_message", "id": "b1_2", "timestamp": "2026-12-17T00:00:04Z", "text": "Turn 2 B", "isStreaming": false, "agentId": "deepseek", "branchId": "br_b" },
                    { "type": "assistant_message", "id": "c1_1", "timestamp": "2026-12-17T00:00:05Z", "text": "Turn 1 C", "isStreaming": false, "agentId": "agy", "branchId": "br_c" },
                    { "type": "assistant_message", "id": "c1_2", "timestamp": "2026-12-17T00:00:06Z", "text": "Turn 2 C", "isStreaming": false, "agentId": "agy", "branchId": "br_c" }
                ],
                "sideBranches": [
                    { "branchId": "br_a", "anchorEntryId": "u1", "agentProfileId": "agy", "status": "active", "mainlineEpoch": 0, "createdAt": "2026-12-17T00:00:01Z" },
                    { "branchId": "br_b", "anchorEntryId": "u1", "agentProfileId": "deepseek", "status": "active", "mainlineEpoch": 0, "createdAt": "2026-12-17T00:00:03Z" },
                    { "branchId": "br_c", "anchorEntryId": "u1", "agentProfileId": "agy", "status": "active", "mainlineEpoch": 0, "createdAt": "2026-12-17T00:00:05Z" }
                ]
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("h-bs")).await;

    // 1. skipSummarization=true skips LLM summarization cleanly!
    engine
        .handle_envelope(Envelope::new(
            "land-skip",
            "session.branch.land",
            now_rfc3339(),
            json!({
                "sessionId": "s-bs",
                "branchId": "br_c",
                "skipSummarization": true,
                "disposeUpstream": false
            }),
        ))
        .await;
    let skip_res = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.land.result"
            && e.correlation_id.as_deref() == Some("land-skip")
    })
    .await;
    assert!(
        !skip_res
            .payload
            .get("summarized")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        "skipSummarization=true must produce summarized=false"
    );
    assert_eq!(summary_calls.load(std::sync::atomic::Ordering::SeqCst), 0);

    // 2. land_batch on multi-turn [br_a, br_b] summarizes BOTH in parallel and converges all 3 siblings onto ONE mergeGroupId!
    engine
        .handle_envelope(Envelope::new(
            "lb-1",
            "session.branch.land_batch",
            now_rfc3339(),
            json!({
                "sessionId": "s-bs",
                "branchIds": ["br_a", "br_b"],
                "disposeUpstream": false
            }),
        ))
        .await;
    let lb_res = next_matching(&mut rx, |e| {
        e.message_type == "session.branch.land_batch.result"
            && e.correlation_id.as_deref() == Some("lb-1")
    })
    .await;
    assert_eq!(summary_calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    let mg = lb_res.payload["mergeGroupId"]
        .as_str()
        .expect("batch land must return shared mergeGroupId");
    let items = lb_res.payload["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["summarized"], true);
    assert_eq!(items[1]["summarized"], true);

    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get("s-bs").unwrap();
        // br_c (previously landed) must have been back-stamped with the exact same mergeGroupId!
        for bid in ["br_a", "br_b", "br_c"] {
            let br = sess
                .state
                .side_branches
                .iter()
                .find(|b| b.branch_id == bid)
                .unwrap();
            assert_eq!(br.merge_group_id.as_deref(), Some(mg));
            let eid = br.summary_entry_id.as_deref().unwrap();
            let entry = sess
                .state
                .entries
                .iter()
                .find(|e| entry_id_of(e) == eid)
                .unwrap();
            if let TranscriptEntry::AssistantMessage {
                merge_group_id,
                text,
                ..
            } = entry
            {
                assert_eq!(merge_group_id.as_deref(), Some(mg));
                if bid == "br_a" {
                    assert_eq!(text, "Concise agy batch summary.");
                } else if bid == "br_b" {
                    assert_eq!(text, "Concise deepseek batch summary.");
                }
            }
        }
    }

    engine.shutdown().await;
}

#[tokio::test]
async fn cold_side_branch_followup_tries_native_session_resume_first_and_falls_back_cleanly() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let reject_resume = Arc::new(AtomicBool::new(false));
    let rpc_log = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let seq = Arc::new(AtomicUsize::new(0));

    struct ColdResumeBranchFactory {
        reject_resume: Arc<AtomicBool>,
        rpc_log: Arc<Mutex<Vec<(String, String)>>>,
        seq: Arc<AtomicUsize>,
    }

    impl AgentTransportFactory for ColdResumeBranchFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _cwd: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            let reject_resume = Arc::clone(&self.reject_resume);
            let rpc_log = Arc::clone(&self.rpc_log);
            let seq = Arc::clone(&self.seq);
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
                                            "sessionCapabilities": { "resume": {}, "close": {} }
                                        },
                                        "agentInfo": { "name": "ColdResumeMock", "version": "1.0.0" }
                                    }
                                });
                                let _ = server_w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/new" => {
                                let n = seq.fetch_add(1, Ordering::Relaxed) + 1;
                                let sid = format!("acp-br-new-{n}");
                                rpc_log
                                    .lock()
                                    .await
                                    .push(("session/new".to_string(), sid.clone()));
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "sessionId": sid }
                                });
                                let _ = server_w.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            "session/resume" => {
                                let sid = msg["params"]["sessionId"]
                                    .as_str()
                                    .unwrap_or("")
                                    .to_string();
                                rpc_log
                                    .lock()
                                    .await
                                    .push(("session/resume".to_string(), sid.clone()));
                                if reject_resume.load(Ordering::Relaxed) {
                                    let resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "error": { "code": -32004, "message": "upstream session expired" }
                                    });
                                    let _ =
                                        server_w.write_all(format!("{resp}\n").as_bytes()).await;
                                } else {
                                    let resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": { "sessionId": sid }
                                    });
                                    let _ =
                                        server_w.write_all(format!("{resp}\n").as_bytes()).await;
                                }
                            }
                            "session/prompt" => {
                                let sid = msg["params"]["sessionId"]
                                    .as_str()
                                    .unwrap_or("")
                                    .to_string();
                                let prompt_text = msg["params"]["prompt"][0]["text"]
                                    .as_str()
                                    .unwrap_or("")
                                    .to_string();
                                rpc_log
                                    .lock()
                                    .await
                                    .push(("session/prompt".to_string(), prompt_text));
                                let notif = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": sid,
                                        "update": {
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": format!("Reply on {sid}") }
                                        }
                                    }
                                });
                                let _ = server_w.write_all(format!("{notif}\n").as_bytes()).await;
                                let done = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "stopReason": "end_turn" }
                                });
                                let _ = server_w.write_all(format!("{done}\n").as_bytes()).await;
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

    let agy_yaml = include_str!("../../../../../spec/providers/antigravity.yaml");
    let agy_manifest = load_provider_manifest_str(agy_yaml, "antigravity.yaml").unwrap();
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "cold-resume-node".to_string(),
            node_name: "Cold Resume Node".to_string(),
            manifests: vec![agy_manifest],
            coalesce_window_ms: 4,
            ..EngineConfig::default()
        },
        Arc::new(ColdResumeBranchFactory {
            reject_resume: Arc::clone(&reject_resume),
            rpc_log: Arc::clone(&rpc_log),
            seq: Arc::clone(&seq),
        }),
    )
    .await
    .expect("engine");
    let mut rx = engine.subscribe_events();

    engine
        .handle_envelope(Envelope::new(
            "c-cr",
            "session.create",
            now_rfc3339(),
            json!({ "sessionId": "s-cr", "agentId": "agy", "workspacePath": "/tmp/acme/demo-app" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("c-cr")).await;

    // 1. Initial broadcast opens fresh side branch `acp-br-new-1`.
    engine
        .handle_envelope(Envelope::new(
            "bc-cr",
            "session.branch.broadcast",
            now_rfc3339(),
            json!({
                "sessionId": "s-cr",
                "prompt": "Explore design options",
                "returnPolicy": "manual",
                "targets": [{ "agentProfileId": "agy" }]
            }),
        ))
        .await;
    let bc_res = next_matching(&mut rx, |e| e.correlation_id.as_deref() == Some("bc-cr")).await;
    let branch_id = bc_res.payload["branches"][0]["branchId"]
        .as_str()
        .unwrap()
        .to_string();

    // Wait deterministically until initial branch turn settles to idle.
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == "s-cr"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|o| {
                    o["op"] == "side_branches_replace"
                        && o["sideBranches"].as_array().is_some_and(|brs| {
                            brs.iter()
                                .any(|b| b["branchId"] == branch_id && b["turnStatus"] == "idle")
                        })
                })
            })
    })
    .await;

    // 2. Simulate cold branch (live subprocess handle evicted while canonical `branch_handles` remains).
    {
        let mut map = engine.inner.sessions.lock().await;
        let sess = map.get_mut("s-cr").unwrap();
        sess.live_branches.remove(&branch_id);
    }

    // Send follow-up: MUST try native `session/resume` with `acp-br-new-1` and skip handoff replay!
    engine
        .handle_envelope(Envelope::new(
            "send-cr-1",
            "session.branch.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-cr",
                "branchId": branch_id,
                "prompt": "Follow up after hours"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.correlation_id.as_deref() == Some("send-cr-1")
    })
    .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == "s-cr"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|o| {
                    o["op"] == "side_branches_replace"
                        && o["sideBranches"].as_array().is_some_and(|brs| {
                            brs.iter()
                                .any(|b| b["branchId"] == branch_id && b["turnStatus"] == "idle")
                        })
                })
            })
    })
    .await;

    {
        let log = rpc_log.lock().await;
        assert!(
            log.iter()
                .any(|(m, v)| m == "session/resume" && v == "acp-br-new-1"),
            "cold side branch follow-up must attempt native session/resume first: {log:?}"
        );
        let resumed_prompt = log
            .iter()
            .rev()
            .find(|(m, _)| m == "session/prompt")
            .map(|(_, body)| body.as_str())
            .unwrap();
        assert_eq!(
            resumed_prompt, "Follow up after hours",
            "natively resumed side branch must not duplicate branch_context or handoff_context"
        );
    }
    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get("s-cr").unwrap();
        let active_handles: Vec<_> = sess
            .state
            .branch_handles
            .iter()
            .filter(|h| h.branch_id == branch_id && h.status == BranchHandleStatus::Active)
            .collect();
        assert_eq!(
            active_handles.len(),
            1,
            "native resume must reuse the existing active branch handle without duplicating it"
        );
        assert_eq!(active_handles[0].acp_session_id, "acp-br-new-1");
    }

    // 3. Evict live handle again AND simulate upstream session expiry (`session/resume` error):
    //    runtime must seamlessly fall back to `session/new` (`acp-br-new-2`) + `cold_context`,
    //    invalidating `acp-br-new-1`!
    reject_resume.store(true, Ordering::Relaxed);
    {
        let mut map = engine.inner.sessions.lock().await;
        let sess = map.get_mut("s-cr").unwrap();
        sess.live_branches.remove(&branch_id);
    }
    engine
        .handle_envelope(Envelope::new(
            "send-cr-2",
            "session.branch.send",
            now_rfc3339(),
            json!({
                "sessionId": "s-cr",
                "branchId": branch_id,
                "prompt": "Recover after upstream eviction"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.correlation_id.as_deref() == Some("send-cr-2")
    })
    .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == "s-cr"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|o| {
                    o["op"] == "side_branches_replace"
                        && o["sideBranches"].as_array().is_some_and(|brs| {
                            brs.iter()
                                .any(|b| b["branchId"] == branch_id && b["turnStatus"] == "idle")
                        })
                })
            })
    })
    .await;

    {
        let log = rpc_log.lock().await;
        assert!(
            log.iter()
                .any(|(m, v)| m == "session/new" && v == "acp-br-new-2"),
            "rejected session/resume must fall back cleanly to session/new: {log:?}"
        );
        let fallback_prompt = log
            .iter()
            .rev()
            .find(|(m, _)| m == "session/prompt")
            .map(|(_, body)| body.as_str())
            .unwrap();
        assert!(
            fallback_prompt.contains("<polyglot_handoff_context>")
                && fallback_prompt.contains("Recover after upstream eviction"),
            "fallback session/new must inject cold handoff context: {fallback_prompt}"
        );
    }
    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get("s-cr").unwrap();
        let old = sess
            .state
            .branch_handles
            .iter()
            .find(|h| h.acp_session_id == "acp-br-new-1")
            .unwrap();
        assert_eq!(old.status, BranchHandleStatus::Invalidated);
        let current = sess
            .state
            .branch_handles
            .iter()
            .find(|h| h.acp_session_id == "acp-br-new-2")
            .unwrap();
        assert_eq!(current.status, BranchHandleStatus::Active);
    }

    engine.shutdown().await;
}
