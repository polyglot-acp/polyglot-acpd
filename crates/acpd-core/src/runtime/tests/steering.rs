use super::*;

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

    // Release turn 1 cleanly and await deterministic idle delta instead of sleeping.
    turn1_gate.notify_one();
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == "s-steer-1"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter()
                    .any(|o| o["op"] == "status_update" && o["status"] == "idle")
            })
    })
    .await;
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
