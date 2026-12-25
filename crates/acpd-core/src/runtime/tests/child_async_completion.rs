//! Deterministic backbone + regression tests for Wave 0 `TD-002a`:
//! - Detached background tasks stay tracked without blocking foreground prompts or idle cancels
//! - Explicit `session.background_task.cancel` (both foreground and soft-yielded local child)
//! - Async `orchestration.child_completed` (default UI-only, opt-in idle wakeup + anti-loop,
//!   busy-parent FIFO queueing, paused-queue/E-Stop respect, soft-yielded failure delivery,
//!   and inbound cross-node `parentNodeId` filtering without re-emission).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::{mpsc, oneshot, Mutex};

use super::*;

#[derive(Debug)]
enum DetachedRelease {
    EndTurn,
    RpcError(String),
    DropTransport,
}

enum PromptScript {
    Immediate {
        reply: String,
    },
    DetachedBackground {
        tool_call_id: String,
        title: String,
        reply: String,
        release_rx: oneshot::Receiver<DetachedRelease>,
    },
    Blocked {
        reply: String,
        started_tx: Option<oneshot::Sender<()>>,
        release_rx: oneshot::Receiver<()>,
    },
}

struct ScriptedAcpFactory {
    next_sid: AtomicUsize,
    scripts: Arc<Mutex<BTreeMap<String, VecDeque<PromptScript>>>>,
    recorded_prompts: Arc<Mutex<Vec<(String, String)>>>,
    cancelled_sids: Arc<Mutex<Vec<String>>>,
}

impl ScriptedAcpFactory {
    fn new() -> Self {
        Self {
            next_sid: AtomicUsize::new(1),
            scripts: Arc::new(Mutex::new(BTreeMap::new())),
            recorded_prompts: Arc::new(Mutex::new(Vec::new())),
            cancelled_sids: Arc::new(Mutex::new(Vec::new())),
        }
    }

    async fn push(&self, acp_sid: &str, script: PromptScript) {
        self.scripts
            .lock()
            .await
            .entry(acp_sid.to_string())
            .or_default()
            .push_back(script);
    }

    async fn prompts_for(&self, acp_sid: &str) -> Vec<String> {
        self.recorded_prompts
            .lock()
            .await
            .iter()
            .filter(|(s, _)| s == acp_sid)
            .map(|(_, t)| t.clone())
            .collect()
    }

    async fn cancels_for(&self, acp_sid: &str) -> usize {
        self.cancelled_sids
            .lock()
            .await
            .iter()
            .filter(|s| s.as_str() == acp_sid)
            .count()
    }
}

async fn write_frames(writer: &Arc<Mutex<Option<tokio::io::DuplexStream>>>, frames: &[Value]) {
    let mut guard = writer.lock().await;
    let Some(w) = guard.as_mut() else {
        return;
    };
    for f in frames {
        let _ = w.write_all(format!("{f}\n").as_bytes()).await;
    }
    let _ = w.flush().await;
}

fn update_frame(acp_sid: &str, update: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "sessionId": acp_sid, "update": update }
    })
}

fn text_chunk(acp_sid: &str, text: &str) -> Value {
    update_frame(
        acp_sid,
        json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": text } }),
    )
}

fn prompt_result(id: &Option<crate::acp::JsonRpcId>, stop_reason: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": { "stopReason": stop_reason } })
}

impl AgentTransportFactory for ScriptedAcpFactory {
    fn connect<'a>(
        &'a self,
        _manifest: &'a ProviderManifest,
        _working_dir: &'a str,
        _env_overrides: &'a BTreeMap<String, String>,
    ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
        let acp_sid = format!("acp-{}", self.next_sid.fetch_add(1, Ordering::SeqCst));
        let scripts = Arc::clone(&self.scripts);
        let recorded = Arc::clone(&self.recorded_prompts);
        let cancelled = Arc::clone(&self.cancelled_sids);
        Box::pin(async move {
            let (client_read, server_write) = tokio::io::duplex(64 * 1024);
            let (server_read, client_write) = tokio::io::duplex(64 * 1024);
            let writer = Arc::new(Mutex::new(Some(server_write)));
            let cancel_slot: Arc<Mutex<Option<oneshot::Sender<()>>>> = Arc::new(Mutex::new(None));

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
                            write_frames(
                                &writer,
                                &[json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": {
                                            "loadSession": true,
                                            "sessionCapabilities": { "resume": {} }
                                        },
                                        "agentInfo": { "name": "ScriptedAgent", "version": "1.0.0" }
                                    }
                                })],
                            )
                            .await;
                        }
                        Some("session/new") => {
                            write_frames(
                                &writer,
                                &[json!({ "jsonrpc": "2.0", "id": frame.id, "result": { "sessionId": acp_sid } })],
                            )
                            .await;
                        }
                        Some("session/cancel") => {
                            cancelled.lock().await.push(acp_sid.clone());
                            if let Some(tx) = cancel_slot.lock().await.take() {
                                let _ = tx.send(());
                            }
                        }
                        Some("session/prompt") => {
                            let prompt_text = frame
                                .params
                                .as_ref()
                                .and_then(|p| p["prompt"].as_array())
                                .map(|arr| {
                                    arr.iter()
                                        .filter_map(|b| b["text"].as_str())
                                        .collect::<Vec<_>>()
                                        .join("\n")
                                })
                                .unwrap_or_default();
                            recorded
                                .lock()
                                .await
                                .push((acp_sid.clone(), prompt_text.clone()));

                            let script = scripts
                                .lock()
                                .await
                                .get_mut(&acp_sid)
                                .and_then(VecDeque::pop_front)
                                .unwrap_or(PromptScript::Immediate {
                                    reply: format!("echo:{prompt_text}"),
                                });

                            let w = Arc::clone(&writer);
                            let sid = acp_sid.clone();
                            let fid = frame.id.clone();
                            let cslot = Arc::clone(&cancel_slot);
                            tokio::spawn(async move {
                                let (c_tx, mut c_rx) = oneshot::channel();
                                *cslot.lock().await = Some(c_tx);
                                match script {
                                    PromptScript::Immediate { reply } => {
                                        write_frames(
                                            &w,
                                            &[
                                                text_chunk(&sid, &reply),
                                                prompt_result(&fid, "end_turn"),
                                            ],
                                        )
                                        .await;
                                    }
                                    PromptScript::DetachedBackground {
                                        tool_call_id,
                                        title,
                                        reply,
                                        release_rx,
                                    } => {
                                        write_frames(
                                            &w,
                                            &[
                                                update_frame(
                                                    &sid,
                                                    json!({
                                                        "sessionUpdate": "tool_call",
                                                        "toolCallId": tool_call_id,
                                                        "title": title,
                                                        "kind": "other",
                                                        "status": "in_progress",
                                                        "rawInput": { "tool": "schedule", "cron": "*/5 * * * *" }
                                                    }),
                                                ),
                                                text_chunk(&sid, &reply),
                                                update_frame(
                                                    &sid,
                                                    json!({ "sessionUpdate": "state_update", "state": "idle" }),
                                                ),
                                            ],
                                        )
                                        .await;
                                        let final_frame = tokio::select! {
                                            res = release_rx => match res.unwrap_or(DetachedRelease::EndTurn) {
                                                DetachedRelease::EndTurn => Some(prompt_result(&fid, "end_turn")),
                                                DetachedRelease::RpcError(msg) => Some(json!({
                                                    "jsonrpc": "2.0",
                                                    "id": fid,
                                                    "error": { "code": -32000, "message": msg }
                                                })),
                                                DetachedRelease::DropTransport => {
                                                    *w.lock().await = None;
                                                    None
                                                }
                                            },
                                            _ = &mut c_rx => Some(prompt_result(&fid, "cancelled")),
                                        };
                                        if let Some(frame) = final_frame {
                                            write_frames(&w, &[frame]).await;
                                        }
                                    }
                                    PromptScript::Blocked {
                                        reply,
                                        started_tx,
                                        release_rx,
                                    } => {
                                        if let Some(tx) = started_tx {
                                            let _ = tx.send(());
                                        }
                                        let stop = tokio::select! {
                                            _ = release_rx => {
                                                write_frames(&w, &[text_chunk(&sid, &reply)]).await;
                                                "end_turn"
                                            }
                                            _ = &mut c_rx => "cancelled",
                                        };
                                        write_frames(&w, &[prompt_result(&fid, stop)]).await;
                                    }
                                }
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

async fn make_engine(factory: Arc<ScriptedAcpFactory>) -> AcpdEngine {
    let mut runtime = crate::config::RuntimeConfig::default();
    runtime.timeouts.background_yield_debounce = Duration::from_millis(20);
    AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-desktop-1".to_string(),
            node_name: "Test Node".to_string(),
            node_kind: NodeKind::Desktop,
            providers_dir: None,
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 1,
            runtime,
            ..EngineConfig::default()
        },
        factory,
    )
    .await
    .expect("create test engine")
}

async fn send(engine: &AcpdEngine, id: &str, msg_type: &str, payload: Value) {
    engine
        .handle_envelope(Envelope::new(id, msg_type, "2026-12-26T01:00:00Z", payload))
        .await;
}

async fn hydrate(engine: &AcpdEngine, session_id: &str, title: &str) {
    send(
        engine,
        &format!("hyd-{session_id}"),
        "session.hydrate",
        json!({ "sessionId": session_id, "title": title, "workspacePath": "/repo", "agentId": "agy" }),
    )
    .await;
}

async fn snapshot(
    engine: &AcpdEngine,
    rx: &mut broadcast::Receiver<Envelope>,
    corr: &str,
    session_id: &str,
) -> Envelope {
    send(
        engine,
        corr,
        "session.subscribe",
        json!({ "sessionId": session_id }),
    )
    .await;
    next_matching(rx, |e| {
        e.message_type == "session.snapshot" && e.correlation_id.as_deref() == Some(corr)
    })
    .await
}

async fn wait_ack(rx: &mut broadcast::Receiver<Envelope>, corr: &str) -> Envelope {
    next_matching(rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some(corr)
    })
    .await
}

async fn dispatch_child(
    engine: &AcpdEngine,
    rx: &mut broadcast::Receiver<Envelope>,
    corr: &str,
    parent_id: &str,
    prompt: &str,
    notify: Option<bool>,
) -> String {
    let mut payload = json!({
        "callerNodeId": "node-desktop-1",
        "callerSessionId": parent_id,
        "workspacePath": "/repo",
        "agentId": "agy",
        "title": "Child Worker",
        "prompt": prompt
    });
    if let Some(n) = notify {
        payload["notifyParentOnComplete"] = json!(n);
    }
    send(engine, corr, "orchestration.send_to_session", payload).await;
    wait_ack(rx, corr).await.payload["detail"]
        .as_str()
        .expect("child session id")
        .to_string()
}

fn is_idle_delta(env: &Envelope, session_id: &str) -> bool {
    env.message_type == "session.delta"
        && env.payload["sessionId"] == session_id
        && env.payload["ops"].as_array().is_some_and(|ops| {
            ops.iter()
                .any(|op| op["op"] == "status_update" && op["status"].as_str() == Some("idle"))
        })
}

fn bg_len(snap: &Envelope) -> usize {
    snap.payload["backgroundTasks"]
        .as_array()
        .map_or(0, Vec::len)
}

#[tokio::test]
async fn detached_background_task_does_not_block_foreground_and_cancels_individually() {
    let factory = Arc::new(ScriptedAcpFactory::new());
    let (bg_tx, bg_rx) = oneshot::channel();
    factory
        .push(
            "acp-1",
            PromptScript::DetachedBackground {
                tool_call_id: "bg-timer-1".into(),
                title: "schedule nightly check".into(),
                reply: "Scheduled timer.".into(),
                release_rx: bg_rx,
            },
        )
        .await;
    factory
        .push(
            "acp-1",
            PromptScript::Immediate {
                reply: "Turn 2 ok".into(),
            },
        )
        .await;
    factory
        .push(
            "acp-1",
            PromptScript::Immediate {
                reply: "Turn 3 ok".into(),
            },
        )
        .await;

    let engine = make_engine(Arc::clone(&factory)).await;
    let mut rx = engine.subscribe_events();
    hydrate(&engine, "parent-1", "Parent").await;

    // 1. Turn 1 starts a detached background task and soft-yields foreground to Idle.
    send(
        &engine,
        "p1",
        "prompt.send",
        json!({ "sessionId": "parent-1", "prompt": "Start timer" }),
    )
    .await;
    let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-1")).await;
    let snap = snapshot(&engine, &mut rx, "sub1", "parent-1").await;
    assert_eq!(snap.payload["header"]["status"], "idle");
    assert_eq!(bg_len(&snap), 1);
    assert_eq!(snap.payload["backgroundTasks"][0]["id"], "bg-timer-1");

    // 2. Idle `prompt.cancel` preserves detached background tasks and sends zero upstream cancels.
    send(
        &engine,
        "cancel-idle",
        "prompt.cancel",
        json!({ "sessionId": "parent-1" }),
    )
    .await;
    let _ = wait_ack(&mut rx, "cancel-idle").await;
    assert_eq!(factory.cancels_for("acp-1").await, 0);

    // 3. New foreground prompt executes without blocking or cancelling bg-timer-1.
    send(
        &engine,
        "p2",
        "prompt.send",
        json!({ "sessionId": "parent-1", "prompt": "Follow-up" }),
    )
    .await;
    assert_eq!(wait_ack(&mut rx, "p2").await.payload["detail"], "accepted");
    let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-1")).await;
    assert_eq!(factory.cancels_for("acp-1").await, 0);
    assert_eq!(
        bg_len(&snapshot(&engine, &mut rx, "sub2", "parent-1").await),
        1
    );

    // 4. Per-task cancel removes only bg-timer-1 while keeping parent healthy for Turn 3.
    send(
        &engine,
        "bg-cancel-1",
        "session.background_task.cancel",
        json!({ "sessionId": "parent-1", "taskId": "bg-timer-1" }),
    )
    .await;
    assert_eq!(
        wait_ack(&mut rx, "bg-cancel-1").await.payload["detail"],
        "background_task_cancelled"
    );
    assert_eq!(
        bg_len(&snapshot(&engine, &mut rx, "sub3", "parent-1").await),
        0
    );

    send(
        &engine,
        "p3",
        "prompt.send",
        json!({ "sessionId": "parent-1", "prompt": "Turn 3" }),
    )
    .await;
    let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-1")).await;

    let _ = bg_tx.send(DetachedRelease::EndTurn);
    engine.shutdown().await;
}

#[tokio::test]
async fn child_completed_default_emits_push_event_without_waking_parent_llm() {
    let factory = Arc::new(ScriptedAcpFactory::new());
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    factory
        .push(
            "acp-1",
            PromptScript::Blocked {
                reply: "A".repeat(700),
                started_tx: Some(started_tx),
                release_rx,
            },
        )
        .await;

    let engine = make_engine(Arc::clone(&factory)).await;
    let mut rx = engine.subscribe_events();
    hydrate(&engine, "parent-1", "Parent").await;

    let child_id = dispatch_child(&engine, &mut rx, "disp-1", "parent-1", "Run audit", None).await;
    started_rx.await.expect("child started");

    let running_snap = snapshot(&engine, &mut rx, "sub-run", "parent-1").await;
    assert_eq!(bg_len(&running_snap), 1);
    assert_eq!(running_snap.payload["backgroundTasks"][0]["id"], child_id);
    assert_eq!(
        running_snap.payload["backgroundTasks"][0]["kind"],
        "subagent"
    );

    release_tx.send(()).unwrap();
    let ev = next_matching(&mut rx, |e| {
        e.message_type == "orchestration.child_completed"
    })
    .await;
    assert_eq!(ev.payload["parentNodeId"], "node-desktop-1");
    assert_eq!(ev.payload["parentSessionId"], "parent-1");
    assert_eq!(ev.payload["childSessionId"], child_id);
    assert_eq!(ev.payload["sourceNodeId"], "node-desktop-1");
    assert_eq!(ev.payload["sourceSessionId"], child_id);
    assert_eq!(ev.payload["status"], "completed");
    assert_eq!(ev.payload["notifyParentOnComplete"], false);
    let summary = ev.payload["summary"].as_str().unwrap();
    assert!(summary.ends_with('…') && summary.chars().count() <= 500);

    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == "parent-1"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|op| {
                    op["op"] == "background_tasks_replace"
                        && op["tasks"].as_array().is_some_and(Vec::is_empty)
                })
            })
    })
    .await;

    let after = snapshot(&engine, &mut rx, "sub-after", "parent-1").await;
    assert_eq!(after.payload["header"]["status"], "idle");
    assert_eq!(after.payload["entries"].as_array().map_or(0, Vec::len), 0);
    assert_eq!(
        after.payload["queuedPrompts"]
            .as_array()
            .map_or(0, Vec::len),
        0
    );
    assert_eq!(factory.recorded_prompts.lock().await.len(), 1);
    engine.shutdown().await;
}

#[tokio::test]
async fn child_completed_opt_in_wakes_idle_parent_without_looping() {
    let factory = Arc::new(ScriptedAcpFactory::new());
    factory
        .push(
            "acp-1",
            PromptScript::Immediate {
                reply: "Audit passed: 0 warnings.".into(),
            },
        )
        .await;
    factory
        .push(
            "acp-2",
            PromptScript::Immediate {
                reply: "Parent acknowledged.".into(),
            },
        )
        .await;

    let engine = make_engine(Arc::clone(&factory)).await;
    let mut rx = engine.subscribe_events();
    hydrate(&engine, "parent-1", "Parent").await;

    let child_id = dispatch_child(
        &engine,
        &mut rx,
        "disp-opt",
        "parent-1",
        "Run audit",
        Some(true),
    )
    .await;

    let mut events = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let env = rx.recv().await.expect("broadcast open");
            if env.message_type == "orchestration.child_completed" {
                events.push(env.clone());
            }
            if is_idle_delta(&env, "parent-1") {
                break;
            }
        }
    })
    .await
    .expect("parent wakeup timed out");

    assert_eq!(events.len(), 1);
    assert_eq!(events[0].payload["childSessionId"], child_id);
    assert_eq!(events[0].payload["notifyParentOnComplete"], true);
    let prompts = factory.prompts_for("acp-2").await;
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0].contains(&child_id) && prompts[0].contains("Audit passed: 0 warnings."));
    engine.shutdown().await;
}

#[tokio::test]
async fn child_completed_opt_in_enqueues_without_interrupting_busy_parent() {
    let factory = Arc::new(ScriptedAcpFactory::new());
    let (p_started_tx, p_started_rx) = oneshot::channel();
    let (p_release_tx, p_release_rx) = oneshot::channel();
    factory
        .push(
            "acp-1",
            PromptScript::Blocked {
                reply: "Parent turn 1 ok.".into(),
                started_tx: Some(p_started_tx),
                release_rx: p_release_rx,
            },
        )
        .await;
    factory
        .push(
            "acp-1",
            PromptScript::Immediate {
                reply: "Parent handled child.".into(),
            },
        )
        .await;
    factory
        .push(
            "acp-2",
            PromptScript::Immediate {
                reply: "Child done while busy.".into(),
            },
        )
        .await;

    let engine = make_engine(Arc::clone(&factory)).await;
    let mut rx = engine.subscribe_events();
    hydrate(&engine, "parent-busy", "Busy Parent").await;

    send(
        &engine,
        "p1",
        "prompt.send",
        json!({ "sessionId": "parent-busy", "prompt": "Long task" }),
    )
    .await;
    p_started_rx.await.expect("parent started");

    let _ = dispatch_child(
        &engine,
        &mut rx,
        "disp-busy",
        "parent-busy",
        "Quick check",
        Some(true),
    )
    .await;

    let q_delta = next_matching(&mut rx, |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == "parent-busy"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|op| {
                    op["op"] == "queue_replace"
                        && op["queuedPrompts"].as_array().is_some_and(|a| a.len() == 1)
                })
            })
    })
    .await;
    let q_text = q_delta.payload["ops"]
        .as_array()
        .unwrap()
        .iter()
        .find(|op| op["op"] == "queue_replace")
        .unwrap()["queuedPrompts"][0]["text"]
        .as_str()
        .unwrap();
    assert!(q_text.contains("Child done while busy."));
    assert_eq!(factory.cancels_for("acp-1").await, 0);

    p_release_tx.send(()).unwrap();
    let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-busy")).await;
    let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-busy")).await;

    let prompts = factory.prompts_for("acp-1").await;
    assert_eq!(prompts.len(), 2);
    assert_eq!(prompts[0], "Long task");
    assert!(prompts[1].contains("Child done while busy."));
    assert_eq!(factory.cancels_for("acp-1").await, 0);
    engine.shutdown().await;
}

#[tokio::test]
async fn child_completed_opt_in_respects_paused_queue_and_fifo_order() {
    let factory = Arc::new(ScriptedAcpFactory::new());
    let (p_started_tx, p_started_rx) = oneshot::channel();
    let (_p_release_tx, p_release_rx) = oneshot::channel();
    // acp-1 = parent Turn 1 (cancelled to trigger E-Stop paused queue)
    factory
        .push(
            "acp-1",
            PromptScript::Blocked {
                reply: "cancelled".into(),
                started_tx: Some(p_started_tx),
                release_rx: p_release_rx,
            },
        )
        .await;
    // acp-2 = child (finishes while parent is Idle with is_queue_paused == true)
    factory
        .push(
            "acp-2",
            PromptScript::Immediate {
                reply: "Child finished during E-Stop.".into(),
            },
        )
        .await;
    // Parent resumes after E-Stop on acp-1 (or reconnected acp-3): register Immediate fallback
    // via default echo so FIFO ordering is directly asserted on recorded_prompts.

    let engine = make_engine(Arc::clone(&factory)).await;
    let mut rx = engine.subscribe_events();
    hydrate(&engine, "parent-paused", "Paused Parent").await;

    // 1. Start Turn 1, enqueue a user follow-up, then hit E-Stop (`prompt.cancel`) -> Idle + paused queue.
    send(
        &engine,
        "p1",
        "prompt.send",
        json!({ "sessionId": "parent-paused", "prompt": "Turn 1" }),
    )
    .await;
    p_started_rx.await.expect("parent turn 1 started");
    send(
        &engine,
        "p-queued",
        "prompt.send",
        json!({ "sessionId": "parent-paused", "prompt": "Earlier user prompt" }),
    )
    .await;
    assert_eq!(
        wait_ack(&mut rx, "p-queued").await.payload["detail"],
        "queued"
    );
    send(
        &engine,
        "stop",
        "prompt.cancel",
        json!({ "sessionId": "parent-paused" }),
    )
    .await;
    let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-paused")).await;

    let paused_snap = snapshot(&engine, &mut rx, "sub-paused", "parent-paused").await;
    assert_eq!(paused_snap.payload["header"]["status"], "idle");
    assert_eq!(paused_snap.payload["isQueuePaused"], true);
    assert_eq!(
        paused_snap.payload["queuedPrompts"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    // 2. Opt-in child completes while parent is Idle+Paused: MUST enqueue behind earlier user prompt, NEVER auto-run.
    let _ = dispatch_child(
        &engine,
        &mut rx,
        "disp-estop",
        "parent-paused",
        "Audit",
        Some(true),
    )
    .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == "parent-paused"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|op| {
                    op["op"] == "queue_replace"
                        && op["queuedPrompts"].as_array().is_some_and(|a| a.len() == 2)
                })
            })
    })
    .await;

    let after_child = snapshot(&engine, &mut rx, "sub-still-paused", "parent-paused").await;
    assert_eq!(after_child.payload["header"]["status"], "idle");
    assert_eq!(after_child.payload["isQueuePaused"], true);
    let q = after_child.payload["queuedPrompts"].as_array().unwrap();
    assert_eq!(q.len(), 2);
    assert_eq!(q[0]["text"], "Earlier user prompt");
    assert!(q[1]["text"]
        .as_str()
        .unwrap()
        .contains("Child finished during E-Stop."));

    // 3. Resuming the queue drains in strict FIFO order (user prompt first, then child notification).
    send(
        &engine,
        "resume-q",
        "prompt.queue.control",
        json!({ "sessionId": "parent-paused", "action": "resume" }),
    )
    .await;
    let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-paused")).await;
    let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-paused")).await;

    let all_prompts: Vec<String> = factory
        .recorded_prompts
        .lock()
        .await
        .iter()
        .filter(|(sid, _)| sid != "acp-2")
        .map(|(_, t)| t.clone())
        .collect();
    assert_eq!(all_prompts.len(), 3);
    assert_eq!(all_prompts[0], "Turn 1");
    assert_eq!(all_prompts[1], "Earlier user prompt");
    assert!(all_prompts[2].contains("Child finished during E-Stop."));
    engine.shutdown().await;
}

#[tokio::test]
async fn soft_yielded_child_failure_and_per_task_cancel_emit_terminal_child_completed() {
    let factory = Arc::new(ScriptedAcpFactory::new());
    let (fail_tx, fail_rx) = oneshot::channel();
    let (_cancel_tx, cancel_rx) = oneshot::channel();
    // acp-1 = child 1 (soft-yields to Idle, then detached RPC fails)
    factory
        .push(
            "acp-1",
            PromptScript::DetachedBackground {
                tool_call_id: "child-bg-fail".into(),
                title: "schedule failing job".into(),
                reply: "Started background job.".into(),
                release_rx: fail_rx,
            },
        )
        .await;
    // acp-2 = child 2 (soft-yields to Idle, then parent cancels it via session.background_task.cancel)
    factory
        .push(
            "acp-2",
            PromptScript::DetachedBackground {
                tool_call_id: "child-bg-cancel".into(),
                title: "schedule cancellable job".into(),
                reply: "Started cancellable job.".into(),
                release_rx: cancel_rx,
            },
        )
        .await;

    let engine = make_engine(Arc::clone(&factory)).await;
    let mut rx = engine.subscribe_events();
    hydrate(&engine, "parent-soft", "Parent").await;

    // Case A: soft-yielded child fails in detached wait -> must emit `failed` and settle parent bg task.
    let child_fail = dispatch_child(
        &engine,
        &mut rx,
        "d-fail",
        "parent-soft",
        "Run bg",
        Some(false),
    )
    .await;
    let _ = next_matching(&mut rx, |e| is_idle_delta(e, &child_fail)).await;
    fail_tx
        .send(DetachedRelease::RpcError("upstream timer crashed".into()))
        .unwrap();
    let ev_fail = next_matching(&mut rx, |e| {
        e.message_type == "orchestration.child_completed"
            && e.payload["childSessionId"] == child_fail
    })
    .await;
    assert_eq!(ev_fail.payload["status"], "failed");
    assert!(ev_fail.payload["summary"]
        .as_str()
        .unwrap()
        .contains("upstream timer crashed"));

    // Case B: soft-yielded local child cancelled via `session.background_task.cancel` -> must stop
    // detached waiter, send upstream session/cancel, and emit `cancelled`.
    let child_cancel = dispatch_child(
        &engine,
        &mut rx,
        "d-cancel",
        "parent-soft",
        "Run bg 2",
        Some(false),
    )
    .await;
    let _ = next_matching(&mut rx, |e| is_idle_delta(e, &child_cancel)).await;

    send(
        &engine,
        "bg-cancel-soft",
        "session.background_task.cancel",
        json!({ "sessionId": "parent-soft", "taskId": child_cancel }),
    )
    .await;
    let ev_cancel = next_matching(&mut rx, |e| {
        e.message_type == "orchestration.child_completed"
            && e.payload["childSessionId"] == child_cancel
    })
    .await;
    assert_eq!(ev_cancel.payload["status"], "cancelled");
    assert_eq!(factory.cancels_for("acp-2").await, 1);
    assert_eq!(
        bg_len(&snapshot(&engine, &mut rx, "sub-after-soft", "parent-soft").await),
        0
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn per_task_cancel_of_local_child_cancels_child_without_disturbing_parent() {
    let factory = Arc::new(ScriptedAcpFactory::new());
    let (p_started_tx, p_started_rx) = oneshot::channel();
    let (p_release_tx, p_release_rx) = oneshot::channel();
    let (c_started_tx, c_started_rx) = oneshot::channel();
    let (_c_release_tx, c_release_rx) = oneshot::channel();
    factory
        .push(
            "acp-1",
            PromptScript::Blocked {
                reply: "Parent stayed alive!".into(),
                started_tx: Some(p_started_tx),
                release_rx: p_release_rx,
            },
        )
        .await;
    factory
        .push(
            "acp-2",
            PromptScript::Blocked {
                reply: "Should cancel".into(),
                started_tx: Some(c_started_tx),
                release_rx: c_release_rx,
            },
        )
        .await;

    let engine = make_engine(Arc::clone(&factory)).await;
    let mut rx = engine.subscribe_events();
    hydrate(&engine, "parent-live", "Live Parent").await;

    send(
        &engine,
        "p-live",
        "prompt.send",
        json!({ "sessionId": "parent-live", "prompt": "Keep working" }),
    )
    .await;
    p_started_rx.await.expect("parent started");

    let child_id = dispatch_child(
        &engine,
        &mut rx,
        "disp-c",
        "parent-live",
        "Slow job",
        Some(false),
    )
    .await;
    c_started_rx.await.expect("child started");

    send(
        &engine,
        "cancel-child",
        "session.background_task.cancel",
        json!({ "sessionId": "parent-live", "taskId": child_id }),
    )
    .await;
    let ev = next_matching(&mut rx, |e| {
        e.message_type == "orchestration.child_completed"
    })
    .await;
    assert_eq!(ev.payload["childSessionId"], child_id);
    assert_eq!(ev.payload["status"], "cancelled");

    assert_eq!(factory.cancels_for("acp-1").await, 0);
    assert_eq!(factory.cancels_for("acp-2").await, 1);
    p_release_tx.send(()).unwrap();
    let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-live")).await;
    engine.shutdown().await;
}

#[tokio::test]
async fn inbound_cross_node_child_completed_routes_only_to_matching_parent_node() {
    let factory = Arc::new(ScriptedAcpFactory::new());
    factory
        .push(
            "acp-1",
            PromptScript::Immediate {
                reply: "Handled remote child.".into(),
            },
        )
        .await;

    let engine = make_engine(Arc::clone(&factory)).await;
    let mut rx = engine.subscribe_events();
    hydrate(&engine, "parent-local", "Local Parent").await;

    // 1. Mismatched `parentNodeId` targeting another desktop MUST be ignored (no wakeup).
    send(
        &engine,
        "hub-other-node",
        "orchestration.child_completed",
        json!({
            "parentNodeId": "node-desktop-other",
            "parentSessionId": "parent-local",
            "childSessionId": "sess-remote-other",
            "sourceNodeId": "node-worker-2",
            "sourceSessionId": "sess-remote-other",
            "status": "completed",
            "summary": "Intended for another desktop.",
            "completedAt": "2026-12-26T01:29:00Z",
            "notifyParentOnComplete": true
        }),
    )
    .await;
    let snap_ignored = snapshot(&engine, &mut rx, "sub-ignored", "parent-local").await;
    assert_eq!(snap_ignored.payload["header"]["status"], "idle");
    assert_eq!(factory.recorded_prompts.lock().await.len(), 0);

    // 2. Matching `parentNodeId` wakes local parent WITHOUT re-emitting `orchestration.child_completed`.
    let (done_tx, mut done_rx) = mpsc::channel::<()>(1);
    let mut rx_watch = engine.subscribe_events();
    let collector = tokio::spawn(async move {
        let mut reemitted = 0usize;
        while let Ok(env) = rx_watch.recv().await {
            if env.message_type == "orchestration.child_completed" {
                reemitted += 1;
            }
            if is_idle_delta(&env, "parent-local") {
                let _ = done_tx.send(()).await;
                break;
            }
        }
        reemitted
    });

    send(
        &engine,
        "hub-fwd-1",
        "orchestration.child_completed",
        json!({
            "parentNodeId": "node-desktop-1",
            "parentSessionId": "parent-local",
            "childSessionId": "sess-remote-worker-7",
            "sourceNodeId": "node-worker-2",
            "sourceSessionId": "sess-remote-worker-7",
            "status": "failed",
            "summary": "Remote build failed on node-worker-2.",
            "completedAt": "2026-12-26T01:30:00Z",
            "notifyParentOnComplete": true
        }),
    )
    .await;

    tokio::time::timeout(Duration::from_secs(5), done_rx.recv())
        .await
        .expect("parent-local wakeup timed out");
    assert_eq!(collector.await.unwrap(), 0);

    let prompts = factory.prompts_for("acp-1").await;
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0].contains("sess-remote-worker-7"));
    assert!(prompts[0].contains("Remote build failed on node-worker-2."));
    engine.shutdown().await;
}

#[tokio::test]
async fn soft_yielded_child_peer_eof_emits_failed_child_completed() {
    let factory = Arc::new(ScriptedAcpFactory::new());
    let (eof_tx, eof_rx) = oneshot::channel();
    factory
        .push(
            "acp-1",
            PromptScript::DetachedBackground {
                tool_call_id: "child-bg-eof".into(),
                title: "schedule crashable job".into(),
                reply: "Started background work.".into(),
                release_rx: eof_rx,
            },
        )
        .await;

    let engine = make_engine(Arc::clone(&factory)).await;
    let mut rx = engine.subscribe_events();
    hydrate(&engine, "parent-eof", "Parent").await;

    let child_id = dispatch_child(
        &engine,
        &mut rx,
        "d-eof",
        "parent-eof",
        "Run bg",
        Some(false),
    )
    .await;
    let _ = next_matching(&mut rx, |e| is_idle_delta(e, &child_id)).await;
    assert_eq!(
        bg_len(&snapshot(&engine, &mut rx, "sub-eof-run", "parent-eof").await),
        1
    );

    // Drop the child transport stream to trigger real `PeerEvent::Closed` while soft-yielded.
    eof_tx.send(DetachedRelease::DropTransport).unwrap();
    let ev = next_matching(&mut rx, |e| {
        e.message_type == "orchestration.child_completed" && e.payload["childSessionId"] == child_id
    })
    .await;
    assert_eq!(ev.payload["status"], "failed");
    assert!(ev.payload["summary"]
        .as_str()
        .unwrap()
        .contains("closed unexpectedly"));

    let _ = next_matching(&mut rx, |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == "parent-eof"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|op| {
                    op["op"] == "background_tasks_replace"
                        && op["tasks"].as_array().is_some_and(Vec::is_empty)
                })
            })
    })
    .await;
    assert_eq!(
        bg_len(&snapshot(&engine, &mut rx, "sub-eof-after", "parent-eof").await),
        0
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn per_task_cancel_of_existing_delegated_local_session_cancels_active_turn() {
    let factory = Arc::new(ScriptedAcpFactory::new());
    let (w_started_tx, w_started_rx) = oneshot::channel();
    let (_w_release_tx, w_release_rx) = oneshot::channel();
    factory
        .push(
            "acp-1",
            PromptScript::Blocked {
                reply: "Should be cancelled".into(),
                started_tx: Some(w_started_tx),
                release_rx: w_release_rx,
            },
        )
        .await;

    let engine = make_engine(Arc::clone(&factory)).await;
    let mut rx = engine.subscribe_events();
    hydrate(&engine, "parent-del", "Parent").await;
    // Standalone existing session with `parent_session_id == None`.
    hydrate(&engine, "worker-existing", "Standalone Worker").await;

    send(
        &engine,
        "disp-existing",
        "orchestration.send_to_session",
        json!({
            "callerNodeId": "node-desktop-1",
            "callerSessionId": "parent-del",
            "sessionId": "worker-existing",
            "prompt": "Run delegated work",
            "notifyParentOnComplete": true
        }),
    )
    .await;
    let _ = wait_ack(&mut rx, "disp-existing").await;
    w_started_rx.await.expect("worker started");

    send(
        &engine,
        "cancel-existing",
        "session.background_task.cancel",
        json!({ "sessionId": "parent-del", "taskId": "worker-existing" }),
    )
    .await;
    let ev = next_matching(&mut rx, |e| {
        e.message_type == "orchestration.child_completed"
            && e.payload["childSessionId"] == "worker-existing"
    })
    .await;
    assert_eq!(ev.payload["status"], "cancelled");
    assert_eq!(factory.cancels_for("acp-1").await, 1);
    engine.shutdown().await;
}
