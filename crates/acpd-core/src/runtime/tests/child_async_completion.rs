//! Focused deterministic tests for Wave 0 `TD-002a`:
//! - Detached background task non-blocking foreground turn semantics & per-task cancellation
//! - Async `orchestration.child_completed` push events (default UI-only vs explicit opt-in
//!   parent LLM wakeup, busy-parent FIFO queueing without interruption, anti-loop guards,
//!   and cross-node inbound delivery without re-emission).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::{mpsc, oneshot, Mutex};

use super::*;

#[derive(Debug, Clone)]
struct RecordedPromptCall {
    acp_sid: String,
    text: String,
}

enum PromptScript {
    /// Immediately emit assistant text and return `end_turn`.
    Immediate { reply: String },
    /// Emit a detached background tool (`schedule`) + assistant message so foreground yields to
    /// `Idle`, then wait on `release_rx` before returning `end_turn` (or cancel on `session/cancel`).
    DetachedBackground {
        tool_call_id: String,
        title: String,
        reply: String,
        release_rx: oneshot::Receiver<()>,
    },
    /// Signal `started_tx`, then wait on `release_rx` (or `session/cancel`) before returning `reply`.
    Blocked {
        reply: String,
        started_tx: Option<oneshot::Sender<()>>,
        release_rx: oneshot::Receiver<()>,
    },
}

struct ScriptedAcpFactory {
    next_sid: AtomicUsize,
    /// Queue of scripts keyed by connection order ("acp-1", "acp-2", ...).
    scripts: Arc<Mutex<BTreeMap<String, VecDeque<PromptScript>>>>,
    recorded_prompts: Arc<Mutex<Vec<RecordedPromptCall>>>,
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

    async fn push_script(&self, acp_sid: &str, script: PromptScript) {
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
            .filter(|c| c.acp_sid == acp_sid)
            .map(|c| c.text.clone())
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

impl AgentTransportFactory for ScriptedAcpFactory {
    fn connect<'a>(
        &'a self,
        _manifest: &'a ProviderManifest,
        _working_dir: &'a str,
        _env_overrides: &'a BTreeMap<String, String>,
    ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
        let sid_num = self.next_sid.fetch_add(1, Ordering::SeqCst);
        let acp_sid = format!("acp-{sid_num}");
        let scripts = Arc::clone(&self.scripts);
        let recorded = Arc::clone(&self.recorded_prompts);
        let cancelled = Arc::clone(&self.cancelled_sids);
        Box::pin(async move {
            let (client_read, server_write) = tokio::io::duplex(64 * 1024);
            let (server_read, client_write) = tokio::io::duplex(64 * 1024);
            let writer = Arc::new(Mutex::new(server_write));
            let cancel_tx_slot: Arc<Mutex<Option<oneshot::Sender<()>>>> =
                Arc::new(Mutex::new(None));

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
                                    "agentInfo": { "name": "ScriptedAgent", "version": "1.0.0" }
                                }
                            });
                            let mut w = writer.lock().await;
                            let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            let _ = w.flush().await;
                        }
                        Some("session/new") => {
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": frame.id,
                                "result": { "sessionId": acp_sid }
                            });
                            let mut w = writer.lock().await;
                            let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                            let _ = w.flush().await;
                        }
                        Some("session/cancel") => {
                            cancelled.lock().await.push(acp_sid.clone());
                            if let Some(tx) = cancel_tx_slot.lock().await.take() {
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
                            recorded.lock().await.push(RecordedPromptCall {
                                acp_sid: acp_sid.clone(),
                                text: prompt_text.clone(),
                            });

                            let script = scripts
                                .lock()
                                .await
                                .get_mut(&acp_sid)
                                .and_then(VecDeque::pop_front)
                                .unwrap_or(PromptScript::Immediate {
                                    reply: format!("echo:{prompt_text}"),
                                });

                            let w_clone = Arc::clone(&writer);
                            let sid_clone = acp_sid.clone();
                            let frame_id = frame.id.clone();
                            let cancel_slot = Arc::clone(&cancel_tx_slot);
                            tokio::spawn(async move {
                                let (c_tx, mut c_rx) = oneshot::channel();
                                *cancel_slot.lock().await = Some(c_tx);
                                match script {
                                    PromptScript::Immediate { reply } => {
                                        let chunk = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": sid_clone,
                                                "update": {
                                                    "sessionUpdate": "agent_message_chunk",
                                                    "content": { "type": "text", "text": reply }
                                                }
                                            }
                                        });
                                        let done = json!({
                                            "jsonrpc": "2.0",
                                            "id": frame_id,
                                            "result": { "stopReason": "end_turn" }
                                        });
                                        let mut w = w_clone.lock().await;
                                        let _ = w
                                            .write_all(format!("{chunk}\n{done}\n").as_bytes())
                                            .await;
                                        let _ = w.flush().await;
                                    }
                                    PromptScript::DetachedBackground {
                                        tool_call_id,
                                        title,
                                        reply,
                                        release_rx,
                                    } => {
                                        let tc = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": sid_clone,
                                                "update": {
                                                    "sessionUpdate": "tool_call",
                                                    "toolCallId": tool_call_id,
                                                    "title": title,
                                                    "kind": "other",
                                                    "status": "in_progress",
                                                    "rawInput": { "tool": "schedule", "cron": "*/5 * * * *" }
                                                }
                                            }
                                        });
                                        let chunk = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": sid_clone,
                                                "update": {
                                                    "sessionUpdate": "agent_message_chunk",
                                                    "content": { "type": "text", "text": reply }
                                                }
                                            }
                                        });
                                        let state_idle = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": sid_clone,
                                                "update": {
                                                    "sessionUpdate": "state_update",
                                                    "state": "idle"
                                                }
                                            }
                                        });
                                        {
                                            let mut w = w_clone.lock().await;
                                            let _ = w
                                                .write_all(
                                                    format!("{tc}\n{chunk}\n{state_idle}\n")
                                                        .as_bytes(),
                                                )
                                                .await;
                                            let _ = w.flush().await;
                                        }
                                        let stop_reason = tokio::select! {
                                            _ = release_rx => "end_turn",
                                            _ = &mut c_rx => "cancelled",
                                        };
                                        let done = json!({
                                            "jsonrpc": "2.0",
                                            "id": frame_id,
                                            "result": { "stopReason": stop_reason }
                                        });
                                        let mut w = w_clone.lock().await;
                                        let _ = w.write_all(format!("{done}\n").as_bytes()).await;
                                        let _ = w.flush().await;
                                    }
                                    PromptScript::Blocked {
                                        reply,
                                        started_tx,
                                        release_rx,
                                    } => {
                                        if let Some(tx) = started_tx {
                                            let _ = tx.send(());
                                        }
                                        let stop_reason = tokio::select! {
                                            _ = release_rx => {
                                                let chunk = json!({
                                                    "jsonrpc": "2.0",
                                                    "method": "session/update",
                                                    "params": {
                                                        "sessionId": sid_clone,
                                                        "update": {
                                                            "sessionUpdate": "agent_message_chunk",
                                                            "content": { "type": "text", "text": reply }
                                                        }
                                                    }
                                                });
                                                let mut w = w_clone.lock().await;
                                                let _ = w.write_all(format!("{chunk}\n").as_bytes()).await;
                                                let _ = w.flush().await;
                                                "end_turn"
                                            }
                                            _ = &mut c_rx => "cancelled",
                                        };
                                        let done = json!({
                                            "jsonrpc": "2.0",
                                            "id": frame_id,
                                            "result": { "stopReason": stop_reason }
                                        });
                                        let mut w = w_clone.lock().await;
                                        let _ = w.write_all(format!("{done}\n").as_bytes()).await;
                                        let _ = w.flush().await;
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

async fn make_test_engine(factory: Arc<ScriptedAcpFactory>) -> AcpdEngine {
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

async fn hydrate_session(engine: &AcpdEngine, session_id: &str, title: &str) {
    engine
        .handle_envelope(Envelope::new(
            format!("hyd-{session_id}"),
            "session.hydrate",
            "2026-12-26T01:00:00Z",
            json!({
                "sessionId": session_id,
                "title": title,
                "workspacePath": "/repo",
                "agentId": "agy"
            }),
        ))
        .await;
}

fn delta_has_idle_status(env: &Envelope, session_id: &str) -> bool {
    if env.message_type != "session.delta" || env.payload["sessionId"] != session_id {
        return false;
    }
    env.payload["ops"].as_array().is_some_and(|ops| {
        ops.iter()
            .any(|op| op["op"] == "status_update" && op["status"].as_str() == Some("idle"))
    })
}

#[tokio::test]
async fn detached_background_task_does_not_block_foreground_and_cancels_individually() {
    let factory = Arc::new(ScriptedAcpFactory::new());
    let (bg_release_tx, bg_release_rx) = oneshot::channel();
    factory
        .push_script(
            "acp-1",
            PromptScript::DetachedBackground {
                tool_call_id: "bg-timer-1".to_string(),
                title: "schedule nightly check".to_string(),
                reply: "Scheduled timer in background.".to_string(),
                release_rx: bg_release_rx,
            },
        )
        .await;
    factory
        .push_script(
            "acp-1",
            PromptScript::Immediate {
                reply: "Foreground turn 2 succeeded!".to_string(),
            },
        )
        .await;
    factory
        .push_script(
            "acp-1",
            PromptScript::Immediate {
                reply: "Foreground turn 3 after per-task cancel!".to_string(),
            },
        )
        .await;

    let engine = make_test_engine(Arc::clone(&factory)).await;
    let mut rx = engine.subscribe_events();
    hydrate_session(&engine, "parent-1", "Parent Session").await;

    // 1. Turn 1 starts a detached background task and soft-yields foreground to Idle.
    engine
        .handle_envelope(Envelope::new(
            "p1",
            "prompt.send",
            "2026-12-26T01:00:01Z",
            json!({ "sessionId": "parent-1", "prompt": "Start background timer" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| delta_has_idle_status(e, "parent-1")).await;

    // Verify snapshot exposes the running background task while foreground status is Idle.
    engine
        .handle_envelope(Envelope::new(
            "sub1",
            "session.subscribe",
            "2026-12-26T01:00:02Z",
            json!({ "sessionId": "parent-1" }),
        ))
        .await;
    let snap = next_matching(&mut rx, |e| {
        e.message_type == "session.snapshot" && e.payload["header"]["id"] == "parent-1"
    })
    .await;
    assert_eq!(snap.payload["header"]["status"], "idle");
    let bg_tasks = snap.payload["backgroundTasks"]
        .as_array()
        .expect("backgroundTasks array");
    assert_eq!(bg_tasks.len(), 1);
    assert_eq!(bg_tasks[0]["id"], "bg-timer-1");
    assert_eq!(bg_tasks[0]["status"], "running");

    // 2. Idle `prompt.cancel` MUST NOT nuke the detached background task or send session/cancel.
    engine
        .handle_envelope(Envelope::new(
            "cancel-idle",
            "prompt.cancel",
            "2026-12-26T01:00:03Z",
            json!({ "sessionId": "parent-1" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("cancel-idle")
    })
    .await;
    assert_eq!(factory.cancels_for("acp-1").await, 0);

    // 3. New foreground prompt dispatches and completes WITHOUT blocking or forcing cancel of bg-timer-1.
    engine
        .handle_envelope(Envelope::new(
            "p2",
            "prompt.send",
            "2026-12-26T01:00:04Z",
            json!({ "sessionId": "parent-1", "prompt": "Regular follow-up question" }),
        ))
        .await;
    let ack2 = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("p2")
    })
    .await;
    assert_eq!(ack2.payload["detail"], "accepted");
    let _ = next_matching(&mut rx, |e| delta_has_idle_status(e, "parent-1")).await;
    assert_eq!(factory.cancels_for("acp-1").await, 0);

    // Background task is STILL tracked after Turn 2 settled!
    engine
        .handle_envelope(Envelope::new(
            "sub2",
            "session.subscribe",
            "2026-12-26T01:00:05Z",
            json!({ "sessionId": "parent-1" }),
        ))
        .await;
    let snap2 = next_matching(&mut rx, |e| {
        e.message_type == "session.snapshot" && e.correlation_id.as_deref() == Some("sub2")
    })
    .await;
    assert_eq!(
        snap2.payload["backgroundTasks"].as_array().unwrap().len(),
        1
    );

    // 4. Cancel ONLY `bg-timer-1` via `session.background_task.cancel`.
    engine
        .handle_envelope(Envelope::new(
            "bg-cancel-1",
            "session.background_task.cancel",
            "2026-12-26T01:00:06Z",
            json!({ "sessionId": "parent-1", "taskId": "bg-timer-1" }),
        ))
        .await;
    let bg_ack = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("bg-cancel-1")
    })
    .await;
    assert_eq!(bg_ack.payload["detail"], "background_task_cancelled");

    // Verify backgroundTasks is now empty while parent remains healthy for Turn 3.
    engine
        .handle_envelope(Envelope::new(
            "sub3",
            "session.subscribe",
            "2026-12-26T01:00:07Z",
            json!({ "sessionId": "parent-1" }),
        ))
        .await;
    let snap3 = next_matching(&mut rx, |e| {
        e.message_type == "session.snapshot" && e.correlation_id.as_deref() == Some("sub3")
    })
    .await;
    assert_eq!(
        snap3.payload["backgroundTasks"]
            .as_array()
            .map_or(0, Vec::len),
        0
    );

    engine
        .handle_envelope(Envelope::new(
            "p3",
            "prompt.send",
            "2026-12-26T01:00:08Z",
            json!({ "sessionId": "parent-1", "prompt": "Third turn still works" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| delta_has_idle_status(e, "parent-1")).await;

    let _ = bg_release_tx.send(());
    engine.shutdown().await;
}

#[tokio::test]
async fn child_completed_default_emits_push_event_without_waking_parent_llm() {
    let factory = Arc::new(ScriptedAcpFactory::new());
    let long_reply = "A".repeat(700);
    let (child_started_tx, child_started_rx) = oneshot::channel();
    let (child_release_tx, child_release_rx) = oneshot::channel();
    factory
        .push_script(
            "acp-1",
            PromptScript::Blocked {
                reply: long_reply,
                started_tx: Some(child_started_tx),
                release_rx: child_release_rx,
            },
        )
        .await;

    let engine = make_test_engine(Arc::clone(&factory)).await;
    let mut rx = engine.subscribe_events();
    hydrate_session(&engine, "parent-1", "Parent Session").await;

    // Dispatch child session with default `notifyParentOnComplete` (omitted -> false).
    engine
        .handle_envelope(Envelope::new(
            "disp-1",
            "orchestration.send_to_session",
            "2026-12-26T01:10:00Z",
            json!({
                "callerNodeId": "node-desktop-1",
                "callerSessionId": "parent-1",
                "workspacePath": "/repo",
                "agentId": "agy",
                "title": "Silent Worker",
                "prompt": "Run background audit"
            }),
        ))
        .await;
    let disp_ack = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("disp-1")
    })
    .await;
    let child_id = disp_ack.payload["detail"]
        .as_str()
        .expect("child session id")
        .to_string();

    // Wait deterministically until child's prompt starts, then verify parent tracks it as a running subagent.
    child_started_rx.await.expect("child started");
    engine
        .handle_envelope(Envelope::new(
            "sub-parent-running",
            "session.subscribe",
            "2026-12-26T01:10:01Z",
            json!({ "sessionId": "parent-1" }),
        ))
        .await;
    let snap_running = next_matching(&mut rx, |e| {
        e.message_type == "session.snapshot"
            && e.correlation_id.as_deref() == Some("sub-parent-running")
    })
    .await;
    let bg = snap_running.payload["backgroundTasks"].as_array().unwrap();
    assert_eq!(bg.len(), 1);
    assert_eq!(bg[0]["id"], child_id);
    assert_eq!(bg[0]["kind"], "subagent");

    // Release child turn and verify `orchestration.child_completed` push event.
    child_release_tx.send(()).unwrap();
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
    let summary = ev.payload["summary"].as_str().expect("summary string");
    assert!(summary.ends_with('…'), "long summary must be truncated");
    assert!(summary.chars().count() <= 500);

    // Wait for parent's background_tasks_replace delta settling child out of active tasks.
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

    // Verify parent NEVER received an LLM turn or queued prompt.
    engine
        .handle_envelope(Envelope::new(
            "sub-parent-after",
            "session.subscribe",
            "2026-12-26T01:10:02Z",
            json!({ "sessionId": "parent-1" }),
        ))
        .await;
    let snap_after = next_matching(&mut rx, |e| {
        e.message_type == "session.snapshot"
            && e.correlation_id.as_deref() == Some("sub-parent-after")
    })
    .await;
    assert_eq!(snap_after.payload["header"]["status"], "idle");
    assert_eq!(
        snap_after.payload["entries"].as_array().map_or(0, Vec::len),
        0
    );
    assert_eq!(
        snap_after.payload["queuedPrompts"]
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
    // acp-1 = child, acp-2 = parent wakeup turn
    factory
        .push_script(
            "acp-1",
            PromptScript::Immediate {
                reply: "Audit passed: 0 warnings.".to_string(),
            },
        )
        .await;
    factory
        .push_script(
            "acp-2",
            PromptScript::Immediate {
                reply: "Parent acknowledged child report.".to_string(),
            },
        )
        .await;

    let engine = make_test_engine(Arc::clone(&factory)).await;
    let mut rx = engine.subscribe_events();
    hydrate_session(&engine, "parent-1", "Parent Session").await;

    engine
        .handle_envelope(Envelope::new(
            "disp-opt-in",
            "orchestration.send_to_session",
            "2026-12-26T01:15:00Z",
            json!({
                "callerNodeId": "node-desktop-1",
                "callerSessionId": "parent-1",
                "workspacePath": "/repo",
                "agentId": "agy",
                "title": "Notify Worker",
                "prompt": "Run audit",
                "notifyParentOnComplete": true
            }),
        ))
        .await;
    let disp_ack = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("disp-opt-in")
    })
    .await;
    let child_id = disp_ack.payload["detail"].as_str().unwrap().to_string();

    // Collect every event until parent-1's wakeup turn finishes and settles to Idle.
    let mut child_completed_events = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let env = rx.recv().await.expect("engine broadcast open");
            if env.message_type == "orchestration.child_completed" {
                child_completed_events.push(env.clone());
            }
            if delta_has_idle_status(&env, "parent-1") {
                break;
            }
        }
    })
    .await
    .expect("timed out waiting for parent wakeup turn");

    // Exactly ONE `orchestration.child_completed` (from child -> parent); parent's wakeup turn
    // must NOT bounce a second `orchestration.child_completed` back to child!
    assert_eq!(child_completed_events.len(), 1);
    assert_eq!(
        child_completed_events[0].payload["childSessionId"],
        child_id
    );
    assert_eq!(
        child_completed_events[0].payload["notifyParentOnComplete"],
        true
    );
    assert_eq!(child_completed_events[0].payload["status"], "completed");

    let parent_prompts = factory.prompts_for("acp-2").await;
    assert_eq!(parent_prompts.len(), 1);
    assert!(parent_prompts[0].contains(&child_id));
    assert!(parent_prompts[0].contains("Audit passed: 0 warnings."));

    engine.shutdown().await;
}

#[tokio::test]
async fn child_completed_opt_in_enqueues_without_interrupting_busy_parent() {
    let factory = Arc::new(ScriptedAcpFactory::new());
    let (parent_started_tx, parent_started_rx) = oneshot::channel();
    let (parent_release_tx, parent_release_rx) = oneshot::channel();
    // acp-1 = parent (Turn 1 blocked, Turn 2 drains queued child notification)
    factory
        .push_script(
            "acp-1",
            PromptScript::Blocked {
                reply: "Parent turn 1 finished cleanly.".to_string(),
                started_tx: Some(parent_started_tx),
                release_rx: parent_release_rx,
            },
        )
        .await;
    factory
        .push_script(
            "acp-1",
            PromptScript::Immediate {
                reply: "Parent processed queued child completion.".to_string(),
            },
        )
        .await;
    // acp-2 = child (finishes immediately while parent is busy)
    factory
        .push_script(
            "acp-2",
            PromptScript::Immediate {
                reply: "Child finished while parent was busy.".to_string(),
            },
        )
        .await;

    let engine = make_test_engine(Arc::clone(&factory)).await;
    let mut rx = engine.subscribe_events();
    hydrate_session(&engine, "parent-busy", "Busy Parent").await;

    // 1. Start parent's active Turn 1 and wait until it is executing.
    engine
        .handle_envelope(Envelope::new(
            "p-busy-1",
            "prompt.send",
            "2026-12-26T01:20:00Z",
            json!({ "sessionId": "parent-busy", "prompt": "Long foreground task" }),
        ))
        .await;
    parent_started_rx.await.expect("parent turn 1 started");

    // 2. Dispatch child with `notifyParentOnComplete: true` while parent is busy.
    engine
        .handle_envelope(Envelope::new(
            "disp-busy",
            "orchestration.send_to_session",
            "2026-12-26T01:20:01Z",
            json!({
                "callerNodeId": "node-desktop-1",
                "callerSessionId": "parent-busy",
                "workspacePath": "/repo",
                "agentId": "agy",
                "title": "Fast Child",
                "prompt": "Quick check",
                "notifyParentOnComplete": true
            }),
        ))
        .await;

    // Wait for `queue_replace` on parent-busy showing the queued child completion notification.
    let q_delta = next_matching(&mut rx, |e| {
        e.message_type == "session.delta"
            && e.payload["sessionId"] == "parent-busy"
            && e.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter().any(|op| {
                    op["op"] == "queue_replace"
                        && op["queuedPrompts"]
                            .as_array()
                            .is_some_and(|arr| arr.len() == 1)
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
    assert!(q_text.contains("Child finished while parent was busy."));

    // Parent active turn must NEVER be cancelled/interrupted!
    assert_eq!(factory.cancels_for("acp-1").await, 0);

    // 3. Release parent Turn 1 -> Turn 1 completes, then queued Turn 2 drains automatically.
    parent_release_tx.send(()).unwrap();
    let _ = next_matching(&mut rx, |e| delta_has_idle_status(e, "parent-busy")).await;
    let _ = next_matching(&mut rx, |e| delta_has_idle_status(e, "parent-busy")).await;

    let parent_prompts = factory.prompts_for("acp-1").await;
    assert_eq!(parent_prompts.len(), 2);
    assert_eq!(parent_prompts[0], "Long foreground task");
    assert!(parent_prompts[1].contains("Child finished while parent was busy."));
    assert_eq!(factory.cancels_for("acp-1").await, 0);

    engine.shutdown().await;
}

#[tokio::test]
async fn per_task_cancel_of_local_child_cancels_child_without_disturbing_parent() {
    let factory = Arc::new(ScriptedAcpFactory::new());
    let (parent_started_tx, parent_started_rx) = oneshot::channel();
    let (parent_release_tx, parent_release_rx) = oneshot::channel();
    let (child_started_tx, child_started_rx) = oneshot::channel();
    let (_child_release_tx, child_release_rx) = oneshot::channel();
    // acp-1 = parent, acp-2 = child
    factory
        .push_script(
            "acp-1",
            PromptScript::Blocked {
                reply: "Parent stayed alive!".to_string(),
                started_tx: Some(parent_started_tx),
                release_rx: parent_release_rx,
            },
        )
        .await;
    factory
        .push_script(
            "acp-2",
            PromptScript::Blocked {
                reply: "Should be cancelled".to_string(),
                started_tx: Some(child_started_tx),
                release_rx: child_release_rx,
            },
        )
        .await;

    let engine = make_test_engine(Arc::clone(&factory)).await;
    let mut rx = engine.subscribe_events();
    hydrate_session(&engine, "parent-live", "Live Parent").await;

    engine
        .handle_envelope(Envelope::new(
            "p-live",
            "prompt.send",
            "2026-12-26T01:25:00Z",
            json!({ "sessionId": "parent-live", "prompt": "Keep working" }),
        ))
        .await;
    parent_started_rx.await.expect("parent started");

    engine
        .handle_envelope(Envelope::new(
            "disp-cancel-target",
            "orchestration.send_to_session",
            "2026-12-26T01:25:01Z",
            json!({
                "callerNodeId": "node-desktop-1",
                "callerSessionId": "parent-live",
                "workspacePath": "/repo",
                "agentId": "agy",
                "title": "Cancellable Child",
                "prompt": "Slow child job",
                "notifyParentOnComplete": false
            }),
        ))
        .await;
    let disp_ack = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("disp-cancel-target")
    })
    .await;
    let child_id = disp_ack.payload["detail"].as_str().unwrap().to_string();
    child_started_rx.await.expect("child started");

    // Cancel ONLY the child via `session.background_task.cancel`.
    engine
        .handle_envelope(Envelope::new(
            "cancel-child-task",
            "session.background_task.cancel",
            "2026-12-26T01:25:02Z",
            json!({ "sessionId": "parent-live", "taskId": child_id }),
        ))
        .await;
    let ev = next_matching(&mut rx, |e| {
        e.message_type == "orchestration.child_completed"
    })
    .await;
    assert_eq!(ev.payload["childSessionId"], child_id);
    assert_eq!(ev.payload["status"], "cancelled");
    assert_eq!(ev.payload["notifyParentOnComplete"], false);

    // Parent had ZERO cancels and completes cleanly when released.
    assert_eq!(factory.cancels_for("acp-1").await, 0);
    assert_eq!(factory.cancels_for("acp-2").await, 1);
    parent_release_tx.send(()).unwrap();
    let _ = next_matching(&mut rx, |e| delta_has_idle_status(e, "parent-live")).await;

    engine.shutdown().await;
}

#[tokio::test]
async fn inbound_cross_node_child_completed_wakes_local_parent_without_re_emitting() {
    let factory = Arc::new(ScriptedAcpFactory::new());
    factory
        .push_script(
            "acp-1",
            PromptScript::Immediate {
                reply: "Handled remote child failure.".to_string(),
            },
        )
        .await;

    let engine = make_test_engine(Arc::clone(&factory)).await;
    let mut rx = engine.subscribe_events();
    hydrate_session(&engine, "parent-local", "Local Parent").await;

    // Inject inbound cross-node `orchestration.child_completed` forwarded by Relay Hub.
    engine
        .handle_envelope(Envelope::new(
            "hub-fwd-1",
            "orchestration.child_completed",
            "2026-12-26T01:30:00Z",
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
        ))
        .await;

    // Collect outbound frames until parent-local finishes its wakeup turn.
    let mut reemitted_child_completed = 0usize;
    let (done_tx, mut done_rx) = mpsc::channel::<()>(1);
    let collector = tokio::spawn(async move {
        while let Ok(env) = rx.recv().await {
            if env.message_type == "orchestration.child_completed" {
                reemitted_child_completed += 1;
            }
            if delta_has_idle_status(&env, "parent-local") {
                let _ = done_tx.send(()).await;
                break;
            }
        }
        reemitted_child_completed
    });

    tokio::time::timeout(Duration::from_secs(5), done_rx.recv())
        .await
        .expect("parent-local wakeup timed out");
    let count = collector.await.unwrap();
    assert_eq!(
        count, 0,
        "inbound cross-node orchestration.child_completed must NEVER be re-emitted"
    );

    let prompts = factory.prompts_for("acp-1").await;
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0].contains("sess-remote-worker-7"));
    assert!(prompts[0].contains("node-worker-2"));
    assert!(prompts[0].contains("Remote build failed on node-worker-2."));

    engine.shutdown().await;
}
