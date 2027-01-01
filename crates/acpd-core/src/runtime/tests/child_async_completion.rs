//! Deterministic backbone + regression tests for Wave 0 `TD-002a`:
//! - Detached background tasks stay tracked without blocking foreground prompts or idle cancels
//! - Explicit `session.background_task.cancel` (running, idle, delegated, soft-yielded, early cold cancel)
//! - Async `orchestration.child_completed` (default UI-only, opt-in idle wakeup + anti-loop,
//!   busy-parent FIFO queueing, paused-queue/E-Stop respect, soft-yield interruptions & auto-compact
//!   guards, and inbound cross-node `parentNodeId` filtering without re-emission).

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
    Immediate(String),
    Detached {
        id: String,
        reply: String,
        usage: Option<(u64, u64)>,
        release_rx: oneshot::Receiver<DetachedRelease>,
    },
    Blocked {
        reply: String,
        started_tx: Option<oneshot::Sender<()>>,
        release_rx: oneshot::Receiver<()>,
    },
    StreamThenBlock {
        first_chunk: String,
        second_chunk: String,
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
            .entry(acp_sid.into())
            .or_default()
            .push_back(script);
    }

    async fn push_imm(&self, acp_sid: &str, reply: &str) {
        self.push(acp_sid, PromptScript::Immediate(reply.into()))
            .await;
    }

    async fn push_detached(
        &self,
        acp_sid: &str,
        id: &str,
        reply: &str,
        usage: Option<(u64, u64)>,
        release_rx: oneshot::Receiver<DetachedRelease>,
    ) {
        let s = PromptScript::Detached {
            id: id.into(),
            reply: reply.into(),
            usage,
            release_rx,
        };
        self.push(acp_sid, s).await;
    }

    async fn push_blocked(
        &self,
        acp_sid: &str,
        reply: &str,
        started_tx: Option<oneshot::Sender<()>>,
        release_rx: oneshot::Receiver<()>,
    ) {
        let s = PromptScript::Blocked {
            reply: reply.into(),
            started_tx,
            release_rx,
        };
        self.push(acp_sid, s).await;
    }

    async fn push_stream_then_block(
        &self,
        acp_sid: &str,
        first_chunk: &str,
        second_chunk: &str,
        started_tx: Option<oneshot::Sender<()>>,
        release_rx: oneshot::Receiver<()>,
    ) {
        let s = PromptScript::StreamThenBlock {
            first_chunk: first_chunk.into(),
            second_chunk: second_chunk.into(),
            started_tx,
            release_rx,
        };
        self.push(acp_sid, s).await;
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
    let Some(w) = guard.as_mut() else { return };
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
                                    "jsonrpc": "2.0", "id": frame.id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": { "loadSession": true, "sessionCapabilities": { "resume": {} } },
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
                                .unwrap_or(PromptScript::Immediate(format!("echo:{prompt_text}")));
                            let (w, sid, fid, cslot) = (
                                Arc::clone(&writer),
                                acp_sid.clone(),
                                frame.id.clone(),
                                Arc::clone(&cancel_slot),
                            );
                            tokio::spawn(async move {
                                let (c_tx, mut c_rx) = oneshot::channel();
                                *cslot.lock().await = Some(c_tx);
                                match script {
                                    PromptScript::Immediate(reply) => {
                                        write_frames(
                                            &w,
                                            &[
                                                text_chunk(&sid, &reply),
                                                prompt_result(&fid, "end_turn"),
                                            ],
                                        )
                                        .await;
                                    }
                                    PromptScript::Detached {
                                        id,
                                        reply,
                                        usage,
                                        release_rx,
                                    } => {
                                        let mut pre = vec![update_frame(
                                            &sid,
                                            json!({
                                                "sessionUpdate": "tool_call", "toolCallId": id,
                                                "title": format!("schedule {id}"), "kind": "other",
                                                "status": "in_progress",
                                                "rawInput": { "tool": "schedule", "cron": "*/5 * * * *" }
                                            }),
                                        )];
                                        if let Some((used, size)) = usage {
                                            pre.push(update_frame(&sid, json!({ "sessionUpdate": "usage_update", "used": used, "size": size })));
                                        }
                                        pre.push(text_chunk(&sid, &reply));
                                        pre.push(update_frame(&sid, json!({ "sessionUpdate": "state_update", "state": "idle" })));
                                        write_frames(&w, &pre).await;
                                        let final_frame = tokio::select! {
                                            res = release_rx => match res.unwrap_or(DetachedRelease::EndTurn) {
                                                DetachedRelease::EndTurn => Some(prompt_result(&fid, "end_turn")),
                                                DetachedRelease::RpcError(msg) => Some(json!({ "jsonrpc": "2.0", "id": fid, "error": { "code": -32000, "message": msg } })),
                                                DetachedRelease::DropTransport => { *w.lock().await = None; None }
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
                                            _ = release_rx => { write_frames(&w, &[text_chunk(&sid, &reply)]).await; "end_turn" }
                                            _ = &mut c_rx => "cancelled",
                                        };
                                        write_frames(&w, &[prompt_result(&fid, stop)]).await;
                                    }
                                    PromptScript::StreamThenBlock {
                                        first_chunk,
                                        second_chunk,
                                        started_tx,
                                        release_rx,
                                    } => {
                                        write_frames(&w, &[text_chunk(&sid, &first_chunk)]).await;
                                        if let Some(tx) = started_tx {
                                            let _ = tx.send(());
                                        }
                                        let stop = tokio::select! {
                                            _ = release_rx => { write_frames(&w, &[text_chunk(&sid, &second_chunk)]).await; "end_turn" }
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

struct Cx {
    factory: Arc<ScriptedAcpFactory>,
    engine: AcpdEngine,
    rx: broadcast::Receiver<Envelope>,
}

impl Cx {
    async fn new(compact_grace: Option<Duration>) -> Self {
        let factory = Arc::new(ScriptedAcpFactory::new());
        let mut runtime = crate::config::RuntimeConfig::default();
        runtime.timeouts.background_yield_debounce = Duration::from_millis(20);
        if let Some(grace) = compact_grace {
            runtime.timeouts.mid_turn_auto_compact_grace = grace;
        }
        let transport: Arc<dyn AgentTransportFactory> = factory.clone();
        let engine = AcpdEngine::with_transport_factory(
            EngineConfig {
                node_id: "node-desktop-1".into(),
                node_name: "Test Node".into(),
                node_kind: NodeKind::Desktop,
                providers_dir: None,
                manifests: vec![fake_manifest("agy"), fake_manifest("codex")],
                coalesce_window_ms: 1,
                runtime,
                ..EngineConfig::default()
            },
            transport,
        )
        .await
        .expect("create test engine");
        let rx = engine.subscribe_events();
        Self {
            factory,
            engine,
            rx,
        }
    }

    async fn send(&self, id: &str, msg_type: &str, payload: Value) {
        self.engine
            .handle_envelope(Envelope::new(id, msg_type, "2026-12-26T01:00:00Z", payload))
            .await;
    }

    async fn hydrate(&self, sid: &str, title: &str) {
        self.send(
            &format!("hyd-{sid}"),
            "session.hydrate",
            json!({ "sessionId": sid, "title": title, "workspacePath": "/repo", "agentId": "agy" }),
        )
        .await;
    }

    async fn prompt(&self, id: &str, sid: &str, text: &str) {
        self.send(
            id,
            "prompt.send",
            json!({ "sessionId": sid, "prompt": text }),
        )
        .await;
    }

    async fn cancel_bg(&self, id: &str, sid: &str, task_id: &str) {
        self.send(
            id,
            "session.background_task.cancel",
            json!({ "sessionId": sid, "taskId": task_id }),
        )
        .await;
    }

    async fn snapshot(&mut self, corr: &str, sid: &str) -> Envelope {
        self.send(corr, "session.subscribe", json!({ "sessionId": sid }))
            .await;
        next_matching(&mut self.rx, |e| {
            e.message_type == "session.snapshot" && e.correlation_id.as_deref() == Some(corr)
        })
        .await
    }

    async fn bg_count(&mut self, corr: &str, sid: &str) -> usize {
        self.snapshot(corr, sid).await.payload["backgroundTasks"]
            .as_array()
            .map_or(0, Vec::len)
    }

    async fn wait_ack(&mut self, corr: &str) -> Envelope {
        next_matching(&mut self.rx, |e| {
            e.message_type == "ack" && e.correlation_id.as_deref() == Some(corr)
        })
        .await
    }

    async fn wait_idle(&mut self, sid: &str) {
        let _ = next_matching(&mut self.rx, |e| is_idle_delta(e, sid)).await;
    }

    async fn wait_child_completed(&mut self, child_id: &str) -> Envelope {
        next_matching(&mut self.rx, |e| {
            e.message_type == "orchestration.child_completed"
                && e.payload["childSessionId"] == child_id
        })
        .await
    }

    async fn expect_child_terminal(&mut self, cid: &str, status: &str, substr: &str) {
        let ev = self.wait_child_completed(cid).await;
        assert_eq!(ev.payload["status"], status);
        assert!(ev.payload["summary"].as_str().unwrap().contains(substr));
    }

    async fn wait_bg_empty(&mut self, sid: &str) {
        let _ = next_matching(&mut self.rx, |e| {
            has_delta_op(e, sid, |op| {
                op["op"] == "background_tasks_replace" && arr_len(&op["tasks"]) == 0
            })
        })
        .await;
    }

    async fn wait_queue_len(&mut self, sid: &str, want: usize) -> Envelope {
        next_matching(&mut self.rx, |e| {
            has_delta_op(e, sid, |op| {
                op["op"] == "queue_replace" && arr_len(&op["queuedPrompts"]) == want
            })
        })
        .await
    }

    async fn dispatch_child(
        &mut self,
        corr: &str,
        parent_id: &str,
        prompt: &str,
        notify: Option<bool>,
    ) -> String {
        let mut payload = json!({
            "callerNodeId": "node-desktop-1", "callerSessionId": parent_id,
            "workspacePath": "/repo", "agentId": "agy", "title": "Child Worker", "prompt": prompt
        });
        if let Some(n) = notify {
            payload["notifyParentOnComplete"] = json!(n);
        }
        self.send(corr, "orchestration.send_to_session", payload)
            .await;
        self.wait_ack(corr).await.payload["detail"]
            .as_str()
            .expect("child session id")
            .to_string()
    }

    async fn shutdown(self) {
        self.engine.shutdown().await;
    }
}

fn has_delta_op(env: &Envelope, sid: &str, pred: impl Fn(&Value) -> bool) -> bool {
    env.message_type == "session.delta"
        && env.payload["sessionId"] == sid
        && env.payload["ops"]
            .as_array()
            .is_some_and(|ops| ops.iter().any(pred))
}

fn is_idle_delta(env: &Envelope, sid: &str) -> bool {
    has_delta_op(env, sid, |op| {
        op["op"] == "status_update" && op["status"].as_str() == Some("idle")
    })
}

fn arr_len(v: &Value) -> usize {
    v.as_array().map_or(0, Vec::len)
}

#[tokio::test]
async fn detached_background_task_does_not_block_foreground_and_cancels_individually() {
    let mut cx = Cx::new(None).await;
    let (bg_tx, bg_rx) = oneshot::channel();
    cx.factory
        .push_detached("acp-1", "bg-timer-1", "Scheduled.", None, bg_rx)
        .await;
    cx.factory.push_imm("acp-1", "Turn 2 ok").await;
    cx.factory.push_imm("acp-1", "Turn 3 ok").await;
    cx.hydrate("parent-1", "Parent").await;

    // 1. Soft-yield to Idle with detached background task tracked.
    cx.prompt("p1", "parent-1", "Start timer").await;
    cx.wait_idle("parent-1").await;
    let snap = cx.snapshot("sub1", "parent-1").await;
    assert_eq!(snap.payload["header"]["status"], "idle");
    assert_eq!(snap.payload["backgroundTasks"][0]["id"], "bg-timer-1");

    // 2. Idle `prompt.cancel` preserves detached tasks with zero upstream cancels.
    cx.send(
        "cancel-idle",
        "prompt.cancel",
        json!({ "sessionId": "parent-1" }),
    )
    .await;
    let _ = cx.wait_ack("cancel-idle").await;
    assert_eq!(cx.factory.cancels_for("acp-1").await, 0);

    // 3. New foreground prompt runs without blocking or cancelling bg-timer-1.
    cx.prompt("p2", "parent-1", "Follow-up").await;
    assert_eq!(cx.wait_ack("p2").await.payload["detail"], "accepted");
    cx.wait_idle("parent-1").await;
    assert_eq!(cx.factory.cancels_for("acp-1").await, 0);
    assert_eq!(cx.bg_count("sub2", "parent-1").await, 1);

    // 4. Per-task cancel removes only bg-timer-1 while keeping parent healthy for Turn 3.
    cx.cancel_bg("bg-cancel-1", "parent-1", "bg-timer-1").await;
    assert_eq!(
        cx.wait_ack("bg-cancel-1").await.payload["detail"],
        "background_task_cancelled"
    );
    assert_eq!(cx.bg_count("sub3", "parent-1").await, 0);

    cx.prompt("p3", "parent-1", "Turn 3").await;
    cx.wait_idle("parent-1").await;
    let _ = bg_tx.send(DetachedRelease::EndTurn);
    cx.shutdown().await;
}

#[tokio::test]
async fn child_completed_default_emits_push_event_without_waking_parent_llm() {
    let mut cx = Cx::new(None).await;
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    cx.factory
        .push_blocked("acp-1", &"A".repeat(700), Some(started_tx), release_rx)
        .await;
    cx.hydrate("parent-1", "Parent").await;
    let initial_updated_at = cx.snapshot("sub-init", "parent-1").await.payload["header"]
        ["updatedAt"]
        .as_str()
        .map(str::to_string);

    let child_id = cx
        .dispatch_child("disp-1", "parent-1", "Run audit", None)
        .await;
    started_rx.await.expect("child started");
    let run_snap = cx.snapshot("sub-run", "parent-1").await;
    assert_eq!(run_snap.payload["backgroundTasks"][0]["id"], child_id);
    assert_eq!(run_snap.payload["backgroundTasks"][0]["kind"], "subagent");

    release_tx.send(()).unwrap();
    let ev = cx.wait_child_completed(&child_id).await;
    assert_eq!(ev.payload["parentNodeId"], "node-desktop-1");
    assert_eq!(ev.payload["parentSessionId"], "parent-1");
    assert_eq!(ev.payload["childTitle"], "Child Worker");
    assert_eq!(ev.payload["sourceNodeId"], "node-desktop-1");
    assert_eq!(ev.payload["sourceSessionId"], child_id);
    assert_eq!(ev.payload["status"], "completed");
    assert_eq!(ev.payload["notifyParentOnComplete"], false);
    let summary = ev.payload["summary"].as_str().unwrap();
    assert!(summary.ends_with('…') && summary.chars().count() <= 500);

    cx.wait_bg_empty("parent-1").await;
    let after = cx.snapshot("sub-after", "parent-1").await;
    assert_eq!(after.payload["header"]["status"], "idle");
    assert_eq!(
        after.payload["header"]["updatedAt"].as_str(),
        initial_updated_at.as_deref(),
        "default UI-only child completion must preserve parent updated_at"
    );
    assert_eq!(arr_len(&after.payload["entries"]), 0);
    assert_eq!(arr_len(&after.payload["queuedPrompts"]), 0);
    assert_eq!(cx.factory.recorded_prompts.lock().await.len(), 1);
    cx.shutdown().await;
}

#[tokio::test]
async fn child_completed_opt_in_handles_idle_busy_and_paused_parent_fifo() {
    let mut cx = Cx::new(None).await;
    let (b_start_tx, b_start_rx) = oneshot::channel();
    let (b_rel_tx, b_rel_rx) = oneshot::channel();
    let (p_start_tx, p_start_rx) = oneshot::channel();
    let (_p_rel_tx, p_rel_rx) = oneshot::channel();

    // Script allocation order: acp-1/2 idle child/parent, acp-3/4 busy parent/child,
    // acp-5/6/7 paused parent (turn 1 cancelled) / child / resumed parent.
    let f = &cx.factory;
    f.push_imm("acp-1", "Audit passed: 0 warnings.").await;
    f.push_imm("acp-2", "Parent acknowledged.").await;
    f.push_blocked("acp-3", "Parent turn 1 ok.", Some(b_start_tx), b_rel_rx)
        .await;
    f.push_imm("acp-3", "Parent handled child.").await;
    f.push_imm("acp-4", "Child done while busy.").await;
    f.push_blocked("acp-5", "cancelled", Some(p_start_tx), p_rel_rx)
        .await;
    f.push_imm("acp-6", "Child finished during E-Stop.").await;

    // 1. Idle parent wakes once without looping.
    cx.hydrate("parent-idle", "Idle Parent").await;
    let idle_child = cx
        .dispatch_child("disp-opt", "parent-idle", "Run audit", Some(true))
        .await;
    let mut events = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let env = cx.rx.recv().await.expect("broadcast open");
            if env.message_type == "orchestration.child_completed" {
                events.push(env.clone());
            }
            if is_idle_delta(&env, "parent-idle") {
                break;
            }
        }
    })
    .await
    .expect("parent wakeup timed out");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].payload["childSessionId"], idle_child);
    assert_eq!(events[0].payload["notifyParentOnComplete"], true);
    let idle_prompts = cx.factory.prompts_for("acp-2").await;
    assert_eq!(idle_prompts.len(), 1);
    assert!(
        idle_prompts[0].contains(&idle_child)
            && idle_prompts[0].contains("Audit passed: 0 warnings.")
    );
    let idle_snap = cx.snapshot("sub-idle-after", "parent-idle").await;
    let idle_entries = idle_snap.payload["entries"].as_array().unwrap();
    assert!(
        !idle_entries.iter().any(|e| e["type"] == "user_prompt"),
        "opt-in idle wakeup must never persist synthetic UserPrompt bubble: {idle_entries:?}"
    );
    let idle_cc: Vec<&Value> = idle_entries
        .iter()
        .filter(|e| e["type"] == "child_completion")
        .collect();
    assert_eq!(idle_cc.len(), 1, "expected exactly 1 ChildCompletion entry");
    assert_eq!(idle_cc[0]["childSessionId"], idle_child);
    assert_eq!(idle_cc[0]["childTitle"], "Child Worker");
    assert_eq!(idle_cc[0]["sourceNodeId"], "node-desktop-1");
    assert_eq!(idle_cc[0]["status"], "completed");
    assert_eq!(idle_cc[0]["summary"], "Audit passed: 0 warnings.");
    assert!(idle_cc[0].get("error").is_none());

    // 2. Busy parent enqueues completion without interrupting active turn.
    cx.hydrate("parent-busy", "Busy Parent").await;
    cx.prompt("pb-1", "parent-busy", "Long task").await;
    b_start_rx.await.expect("busy parent started");
    let busy_child = cx
        .dispatch_child("disp-busy", "parent-busy", "Quick check", Some(true))
        .await;
    let q_delta = cx.wait_queue_len("parent-busy", 1).await;
    let q_text = q_delta.payload["ops"]
        .as_array()
        .unwrap()
        .iter()
        .find(|op| op["op"] == "queue_replace")
        .unwrap()["queuedPrompts"][0]["text"]
        .as_str()
        .unwrap();
    assert!(q_text.contains("Child done while busy."));
    assert_eq!(cx.factory.cancels_for("acp-3").await, 0);
    b_rel_tx.send(()).unwrap();
    cx.wait_idle("parent-busy").await;
    cx.wait_idle("parent-busy").await;
    let busy_prompts = cx.factory.prompts_for("acp-3").await;
    assert_eq!(busy_prompts.len(), 2);
    assert_eq!(busy_prompts[0], "Long task");
    assert!(busy_prompts[1].contains("Child done while busy."));
    assert_eq!(cx.factory.cancels_for("acp-3").await, 0);
    let busy_snap = cx.snapshot("sub-busy-after", "parent-busy").await;
    let busy_entries = busy_snap.payload["entries"].as_array().unwrap();
    let busy_user_prompts: Vec<&Value> = busy_entries
        .iter()
        .filter(|e| e["type"] == "user_prompt")
        .collect();
    assert_eq!(
        busy_user_prompts.len(),
        1,
        "busy parent must only have the real user prompt, never a synthetic [Child session] bubble"
    );
    assert_eq!(busy_user_prompts[0]["text"], "Long task");
    let busy_cc: Vec<&Value> = busy_entries
        .iter()
        .filter(|e| e["type"] == "child_completion")
        .collect();
    assert_eq!(
        busy_cc.len(),
        1,
        "busy queued child completion must produce exactly 1 ChildCompletion entry (no dupes)"
    );
    assert_eq!(busy_cc[0]["childSessionId"], busy_child);
    assert_eq!(busy_cc[0]["childTitle"], "Child Worker");
    assert_eq!(busy_cc[0]["status"], "completed");
    assert_eq!(busy_cc[0]["summary"], "Child done while busy.");

    // 3. Paused queue (post-cancel E-Stop) stays paused and preserves FIFO order on resume.
    cx.hydrate("parent-paused", "Paused Parent").await;
    cx.prompt("pp-1", "parent-paused", "Turn 1").await;
    p_start_rx.await.expect("paused parent started");
    cx.prompt("pp-q", "parent-paused", "Earlier user prompt")
        .await;
    assert_eq!(cx.wait_ack("pp-q").await.payload["detail"], "queued");
    cx.send(
        "stop",
        "prompt.cancel",
        json!({ "sessionId": "parent-paused" }),
    )
    .await;
    cx.wait_idle("parent-paused").await;
    assert_eq!(
        cx.snapshot("sub-paused", "parent-paused").await.payload["isQueuePaused"],
        true
    );

    let _ = cx
        .dispatch_child("disp-estop", "parent-paused", "Audit", Some(true))
        .await;
    let _ = cx.wait_queue_len("parent-paused", 2).await;
    let after = cx.snapshot("sub-still-paused", "parent-paused").await;
    assert_eq!(after.payload["header"]["status"], "idle");
    assert_eq!(after.payload["isQueuePaused"], true);
    let q = after.payload["queuedPrompts"].as_array().unwrap();
    assert_eq!(q[0]["text"], "Earlier user prompt");
    assert!(q[1]["text"]
        .as_str()
        .unwrap()
        .contains("Child finished during E-Stop."));

    cx.send(
        "resume-q",
        "prompt.queue.control",
        json!({ "sessionId": "parent-paused", "action": "resume" }),
    )
    .await;
    cx.wait_idle("parent-paused").await;
    cx.wait_idle("parent-paused").await;
    let paused_prompts: Vec<String> = cx
        .factory
        .recorded_prompts
        .lock()
        .await
        .iter()
        .filter(|(sid, _)| sid == "acp-5" || sid == "acp-7")
        .map(|(_, t)| t.clone())
        .collect();
    assert_eq!(paused_prompts.len(), 3);
    assert_eq!(paused_prompts[0], "Turn 1");
    assert_eq!(paused_prompts[1], "Earlier user prompt");
    assert!(paused_prompts[2].contains("Child finished during E-Stop."));
    cx.shutdown().await;
}

#[tokio::test]
async fn inbound_cross_node_child_completed_routes_only_to_matching_parent_node() {
    let cx = Cx::new(None).await;
    cx.factory.push_imm("acp-1", "Handled remote child.").await;
    cx.hydrate("parent-local", "Local Parent").await;

    let mk = |parent_node: &str, child: &str, status: &str, summary: &str| {
        json!({
            "parentNodeId": parent_node, "parentSessionId": "parent-local",
            "childSessionId": child, "sourceNodeId": "node-worker-2", "sourceSessionId": child,
            "status": status, "summary": summary, "completedAt": "2026-12-26T01:30:00Z",
            "notifyParentOnComplete": true
        })
    };

    // 1. Mismatched `parentNodeId` is ignored.
    cx.send(
        "hub-other",
        "orchestration.child_completed",
        mk(
            "node-desktop-other",
            "sess-remote-other",
            "completed",
            "Other desktop",
        ),
    )
    .await;
    assert_eq!(cx.factory.recorded_prompts.lock().await.len(), 0);

    // 2. Matching `parentNodeId` wakes local parent with zero re-emission.
    let (done_tx, mut done_rx) = mpsc::channel::<()>(1);
    let mut rx_watch = cx.engine.subscribe_events();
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

    cx.send(
        "hub-fwd-1",
        "orchestration.child_completed",
        mk(
            "node-desktop-1",
            "sess-remote-worker-7",
            "failed",
            "Remote build failed",
        ),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(5), done_rx.recv())
        .await
        .expect("parent-local wakeup timed out");
    assert_eq!(collector.await.unwrap(), 0);
    let prompts = cx.factory.prompts_for("acp-1").await;
    assert_eq!(prompts.len(), 1);
    assert!(
        prompts[0].contains("sess-remote-worker-7") && prompts[0].contains("Remote build failed")
    );
    cx.shutdown().await;
}

#[tokio::test]
async fn per_task_cancel_handles_running_idle_delegated_and_early_cold_child() {
    let mut cx = Cx::new(None).await;
    let (p_tx, p_rx) = oneshot::channel();
    let (p_rel_tx, p_rel_rx) = oneshot::channel();
    let (c_tx, c_rx) = oneshot::channel();
    let (_c_rel_tx, c_rel_rx) = oneshot::channel();
    let (w_tx, w_rx) = oneshot::channel();
    let (_w_rel_tx, w_rel_rx) = oneshot::channel();
    let (_cold_rel_tx, cold_rel_rx) = oneshot::channel();

    let f = &cx.factory;
    f.push_blocked("acp-1", "Parent alive!", Some(p_tx), p_rel_rx)
        .await;
    f.push_blocked("acp-2", "Cancel child", Some(c_tx), c_rel_rx)
        .await;
    f.push_blocked("acp-3", "Cancel delegated", Some(w_tx), w_rel_rx)
        .await;
    f.push_blocked("acp-4", "Cancel early cold", None, cold_rel_rx)
        .await;
    cx.hydrate("parent-live", "Live Parent").await;
    cx.hydrate("worker-existing", "Standalone Worker").await;

    // 1. Running spawned child cancelled while parent is busy: parent undisturbed.
    cx.prompt("p-live", "parent-live", "Keep working").await;
    p_rx.await.expect("parent started");
    let child_id = cx
        .dispatch_child("disp-c", "parent-live", "Slow job", Some(false))
        .await;
    c_rx.await.expect("child started");
    cx.cancel_bg("cancel-child", "parent-live", &child_id).await;
    assert_eq!(
        cx.wait_child_completed(&child_id).await.payload["status"],
        "cancelled"
    );
    assert_eq!(cx.factory.cancels_for("acp-1").await, 0);
    assert_eq!(cx.factory.cancels_for("acp-2").await, 1);

    // 2. Re-cancelling the now-idle child returns `not_found` and leaves `isQueuePaused == false`.
    cx.cancel_bg("cancel-idle-c", "parent-live", &child_id)
        .await;
    let err = next_matching(&mut cx.rx, |e| {
        e.message_type == "error" && e.correlation_id.as_deref() == Some("cancel-idle-c")
    })
    .await;
    assert_eq!(err.payload["code"], "not_found");
    assert_eq!(
        cx.snapshot("sub-idle-c", &child_id).await.payload["isQueuePaused"],
        false
    );

    // 3. Standalone delegated session (`parent_session_id == None`) cancels cleanly.
    cx.send("disp-existing", "orchestration.send_to_session", json!({
        "callerNodeId": "node-desktop-1", "callerSessionId": "parent-live",
        "sessionId": "worker-existing", "prompt": "Run delegated", "notifyParentOnComplete": false
    })).await;
    let _ = cx.wait_ack("disp-existing").await;
    w_rx.await.expect("worker started");
    cx.cancel_bg("cancel-existing", "parent-live", "worker-existing")
        .await;
    assert_eq!(
        cx.wait_child_completed("worker-existing").await.payload["status"],
        "cancelled"
    );
    assert_eq!(cx.factory.cancels_for("acp-3").await, 1);

    // 4. R1 regression: cancelling a cold child IMMEDIATELY after `ack` still emits `cancelled`.
    let cold_id = cx
        .dispatch_child("disp-cold", "parent-live", "Cold job", Some(false))
        .await;
    cx.cancel_bg("cancel-cold", "parent-live", &cold_id).await;
    assert_eq!(
        cx.wait_child_completed(&cold_id).await.payload["status"],
        "cancelled"
    );

    p_rel_tx.send(()).unwrap();
    cx.wait_idle("parent-live").await;
    assert_eq!(cx.bg_count("sub-live-end", "parent-live").await, 0);
    cx.shutdown().await;
}

#[tokio::test]
async fn soft_yielded_child_interruptions_emit_terminal_child_completed() {
    let mut cx = Cx::new(None).await;
    let (fail_tx, fail_rx) = oneshot::channel();
    let (eof_tx, eof_rx) = oneshot::channel();
    let (_cancel_tx, cancel_rx) = oneshot::channel();
    let (_sw_tx, sw_rx) = oneshot::channel();
    let (_cmp_tx, cmp_rx) = oneshot::channel();
    let f = &cx.factory;
    f.push_detached("acp-1", "bg-fail", "bg1", None, fail_rx)
        .await;
    f.push_detached("acp-2", "bg-eof", "bg2", None, eof_rx)
        .await;
    f.push_detached("acp-3", "bg-cancel", "bg3", None, cancel_rx)
        .await;
    f.push_detached("acp-4", "bg-sw", "bg4", None, sw_rx).await;
    f.push_detached("acp-5", "bg-cmp", "bg5", None, cmp_rx)
        .await;
    f.push_imm("acp-6", "Compacted summary.").await;
    cx.hydrate("parent-soft", "Parent").await;

    // (a) Detached RPC error -> `failed`
    let c1 = cx
        .dispatch_child("d1", "parent-soft", "bg1", Some(false))
        .await;
    cx.wait_idle(&c1).await;
    fail_tx
        .send(DetachedRelease::RpcError("upstream timer crashed".into()))
        .unwrap();
    cx.expect_child_terminal(&c1, "failed", "upstream timer crashed")
        .await;
    cx.wait_bg_empty("parent-soft").await;

    // (b) Transport EOF (`PeerEvent::Closed`) -> `failed`
    let c2 = cx
        .dispatch_child("d2", "parent-soft", "bg2", Some(false))
        .await;
    cx.wait_idle(&c2).await;
    eof_tx.send(DetachedRelease::DropTransport).unwrap();
    cx.expect_child_terminal(&c2, "failed", "closed unexpectedly")
        .await;
    cx.wait_bg_empty("parent-soft").await;

    // (c) `session.background_task.cancel` on soft-yielded local child -> `cancelled` + upstream cancel
    let c3 = cx
        .dispatch_child("d3", "parent-soft", "bg3", Some(false))
        .await;
    cx.wait_idle(&c3).await;
    cx.cancel_bg("bg-cancel-c3", "parent-soft", &c3).await;
    cx.expect_child_terminal(&c3, "cancelled", "").await;
    assert_eq!(cx.factory.cancels_for("acp-3").await, 1);
    assert_eq!(cx.bg_count("sub-c3", "parent-soft").await, 0);

    // (d) `session.switch_provider` -> `cancelled`
    let c4 = cx
        .dispatch_child("d4", "parent-soft", "bg4", Some(false))
        .await;
    cx.wait_idle(&c4).await;
    cx.send(
        "sw-c4",
        "session.switch_provider",
        json!({ "sessionId": c4, "targetAgentId": "codex" }),
    )
    .await;
    cx.expect_child_terminal(&c4, "cancelled", "Provider switch")
        .await;
    cx.wait_bg_empty("parent-soft").await;

    // (e) `session.compact` -> `cancelled`
    let c5 = cx
        .dispatch_child("d5", "parent-soft", "bg5", Some(false))
        .await;
    cx.wait_idle(&c5).await;
    cx.send("cmp-c5", "session.compact", json!({ "sessionId": c5 }))
        .await;
    cx.expect_child_terminal(&c5, "cancelled", "Session compaction")
        .await;
    cx.wait_bg_empty("parent-soft").await;

    assert_eq!(cx.bg_count("sub-soft-end", "parent-soft").await, 0);
    cx.shutdown().await;
}

#[tokio::test]
async fn soft_yielded_child_skips_post_turn_auto_compact_and_settles_pending_compact() {
    // Part A: Track 2 `post_turn_auto_compact` (`!yielded_to_background` guard) MUST NOT abort
    // a live detached job when `pending_compaction == None` and `used >= limit`.
    let mut cx_a = Cx::new(None).await;
    let (seed_tx, seed_rx) = oneshot::channel();
    let _ = seed_tx.send(DetachedRelease::EndTurn);
    let (rel_a_tx, rel_a_rx) = oneshot::channel();
    cx_a.factory
        .push_detached("acp-1", "bg-seed", "Seeded.", Some((800, 1000)), seed_rx)
        .await;
    cx_a.factory
        .push_detached("acp-1", "bg-keep", "Background active.", None, rel_a_rx)
        .await;
    cx_a.hydrate("parent-ac", "Parent").await;
    cx_a.send("mk-ac", "session.create", json!({ "sessionId": "child-ac", "title": "Child", "workspacePath": "/repo", "agentId": "agy", "parentSessionId": "parent-ac" })).await;
    let _ = cx_a.wait_ack("mk-ac").await;
    cx_a.prompt("seed-ac", "child-ac", "Seed usage").await;
    let _ = cx_a.wait_child_completed("child-ac").await;
    cx_a.send("upd-ac", "session.update", json!({ "sessionId": "child-ac", "compactionPolicy": { "postTurnAutoCompact": true, "budgetPercent": 50 } })).await;
    let _ = cx_a.wait_ack("upd-ac").await;
    cx_a.prompt("run-ac", "child-ac", "Start bg").await;
    cx_a.wait_idle("child-ac").await;
    assert_eq!(cx_a.bg_count("sub-ac-mid", "parent-ac").await, 1);
    rel_a_tx.send(DetachedRelease::EndTurn).unwrap();
    cx_a.expect_child_terminal("child-ac", "completed", "Background active.")
        .await;
    cx_a.shutdown().await;

    // Part B: Mid-turn `pending_compaction` armed before soft-yield supersedes the detached
    // waiter and emits `orchestration.child_completed(cancelled)`.
    let mut cx_b = Cx::new(Some(Duration::from_secs(5))).await;
    let (_rel_b_tx, rel_b_rx) = oneshot::channel();
    cx_b.factory
        .push_detached("acp-1", "bg-pc", "Yielding.", Some((800, 1000)), rel_b_rx)
        .await;
    cx_b.factory.push_imm("acp-2", "Compacted summary.").await;
    cx_b.hydrate("parent-pc", "Parent").await;
    cx_b.send("mk-pc", "session.create", json!({
        "sessionId": "child-pc", "title": "Child", "workspacePath": "/repo", "agentId": "agy",
        "parentSessionId": "parent-pc", "compactionPolicy": { "postTurnAutoCompact": true, "budgetPercent": 50 }
    })).await;
    let _ = cx_b.wait_ack("mk-pc").await;
    cx_b.prompt("run-pc", "child-pc", "Run bg").await;
    cx_b.expect_child_terminal("child-pc", "cancelled", "Session compaction")
        .await;
    cx_b.wait_bg_empty("parent-pc").await;
    assert_eq!(cx_b.bg_count("sub-pc-end", "parent-pc").await, 0);
    cx_b.shutdown().await;
}

#[tokio::test]
async fn child_completion_cross_node_title_priority_empty_summary_and_cold_hydrate_roundtrip() {
    let mut cx = Cx::new(None).await;
    cx.factory.push_imm("acp-1", "Ack failed remote.").await;
    cx.factory.push_imm("acp-1", "Ack fallback local.").await;
    cx.factory.push_imm("acp-1", "Ack empty summary.").await;

    let historical_updated = "2026-12-20T01:00:00Z";
    cx.send(
        "hyd-parent",
        "session.hydrate",
        json!({
            "sessionId": "parent-rt",
            "title": "Roundtrip Parent",
            "workspacePath": "/repo",
            "agentId": "agy",
            "createdAt": historical_updated,
            "updatedAt": historical_updated
        }),
    )
    .await;
    let _ = cx.wait_ack("hyd-parent").await;

    // Seed a local child session to verify title priority (event childTitle wins; absent falls back to local map).
    cx.send(
        "hyd-local-child",
        "session.hydrate",
        json!({
            "sessionId": "child-local-fallback",
            "title": "Local Map Fallback Title",
            "workspacePath": "/repo",
            "agentId": "agy"
        }),
    )
    .await;
    let _ = cx.wait_ack("hyd-local-child").await;

    // 1. Cross-node failed child carrying explicit `childTitle` (not present in local map).
    cx.send(
        "inb-1",
        "orchestration.child_completed",
        json!({
            "parentNodeId": "node-desktop-1",
            "parentSessionId": "parent-rt",
            "childSessionId": "child-remote-fail",
            "childTitle": "Remote CI Runner",
            "sourceNodeId": "node-worker-9",
            "sourceSessionId": "child-remote-fail",
            "status": "failed",
            "summary": "Build failed: exit status 101",
            "completedAt": "2026-12-28T09:40:00Z",
            "notifyParentOnComplete": true
        }),
    )
    .await;
    let delta_1 = next_matching(&mut cx.rx, |e| {
        has_delta_op(e, "parent-rt", |op| {
            op["op"] == "entry_append" && op["entry"]["type"] == "child_completion"
        })
    })
    .await;
    let appended_1 = delta_1.payload["ops"]
        .as_array()
        .unwrap()
        .iter()
        .find(|op| op["op"] == "entry_append")
        .unwrap()["entry"]
        .clone();
    assert_eq!(appended_1["childSessionId"], "child-remote-fail");
    assert_eq!(appended_1["childTitle"], "Remote CI Runner");
    assert_eq!(appended_1["sourceNodeId"], "node-worker-9");
    assert_eq!(appended_1["status"], "failed");
    assert!(appended_1.get("summary").is_none());
    assert_eq!(appended_1["error"], "Build failed: exit status 101");
    cx.wait_idle("parent-rt").await;

    // 2. Event omitting `childTitle` falls back to local session map.
    cx.send(
        "inb-2",
        "orchestration.child_completed",
        json!({
            "parentNodeId": "node-desktop-1",
            "parentSessionId": "parent-rt",
            "childSessionId": "child-local-fallback",
            "sourceNodeId": "node-desktop-1",
            "sourceSessionId": "child-local-fallback",
            "status": "completed",
            "summary": "Fallback title verified.",
            "completedAt": "2026-12-28T09:41:00Z",
            "notifyParentOnComplete": true
        }),
    )
    .await;
    cx.wait_idle("parent-rt").await;

    // 3. Cancelled event with whitespace-only summary serializes `summary: None` (omitted) and `error: None`.
    cx.send(
        "inb-3",
        "orchestration.child_completed",
        json!({
            "parentNodeId": "node-desktop-1",
            "parentSessionId": "parent-rt",
            "childSessionId": "child-empty-sum",
            "childTitle": "Silent Worker",
            "sourceNodeId": "node-worker-9",
            "sourceSessionId": "child-empty-sum",
            "status": "cancelled",
            "summary": "   \n  ",
            "completedAt": "2026-12-28T09:42:00Z",
            "notifyParentOnComplete": true
        }),
    )
    .await;
    cx.wait_idle("parent-rt").await;

    // Verify snapshot entries, zero fake UserPrompts, and advanced `updatedAt`.
    let snap = cx.snapshot("sub-rt-before", "parent-rt").await;
    assert_ne!(
        snap.payload["header"]["updatedAt"].as_str(),
        Some(historical_updated),
        "opt-in child completion must advance parent updated_at"
    );
    let entries_before = snap.payload["entries"].as_array().unwrap().clone();
    assert!(
        !entries_before.iter().any(|e| e["type"] == "user_prompt"),
        "must contain zero synthetic UserPrompt entries: {entries_before:?}"
    );
    let cc_before: Vec<&Value> = entries_before
        .iter()
        .filter(|e| e["type"] == "child_completion")
        .collect();
    assert_eq!(cc_before.len(), 3);
    assert_eq!(cc_before[0]["childTitle"], "Remote CI Runner");
    assert_eq!(cc_before[0]["status"], "failed");
    assert_eq!(cc_before[0]["error"], "Build failed: exit status 101");
    assert!(cc_before[0].get("summary").is_none());

    assert_eq!(cc_before[1]["childSessionId"], "child-local-fallback");
    assert_eq!(cc_before[1]["childTitle"], "Local Map Fallback Title");
    assert_eq!(cc_before[1]["status"], "completed");
    assert_eq!(cc_before[1]["summary"], "Fallback title verified.");
    assert!(cc_before[1].get("error").is_none());

    assert_eq!(cc_before[2]["childSessionId"], "child-empty-sum");
    assert_eq!(cc_before[2]["childTitle"], "Silent Worker");
    assert_eq!(cc_before[2]["status"], "cancelled");
    assert!(cc_before[2].get("summary").is_none());
    assert!(cc_before[2].get("error").is_none());

    // 4. Cold-reload via `session.hydrate` preserves every ChildCompletion entry verbatim!
    let saved_updated_at = snap.payload["header"]["updatedAt"].clone();
    cx.send(
        "rehydrate-parent",
        "session.hydrate",
        json!({
            "sessionId": "parent-rt",
            "title": "Roundtrip Parent",
            "workspacePath": "/repo",
            "agentId": "agy",
            "createdAt": historical_updated,
            "updatedAt": saved_updated_at,
            "entries": entries_before
        }),
    )
    .await;
    let _ = cx.wait_ack("rehydrate-parent").await;

    let snap_after = cx.snapshot("sub-rt-after", "parent-rt").await;
    assert_eq!(snap_after.payload["entries"], json!(entries_before));
    assert_eq!(snap_after.payload["header"]["updatedAt"], saved_updated_at);
    assert_eq!(
        snap_after.payload["header"]["entryCount"].as_u64(),
        Some(entries_before.len() as u64)
    );
    cx.shutdown().await;
}

#[tokio::test]
async fn cold_hydrated_paused_child_completion_wakeup_preserves_suppression_anti_loop_and_dedup() {
    let mut cx = Cx::new(None).await;
    let (started_tx, started_rx) = oneshot::channel();
    let (_release_tx, release_rx) = oneshot::channel();
    cx.factory
        .push_blocked("acp-1", "Blocked parent turn", Some(started_tx), release_rx)
        .await;

    // 1. Start a busy parent turn, deliver an opt-in child completion while busy so it queues,
    // then trigger E-Stop (`prompt.cancel`) so the queued child wakeup stays paused in `queuedPrompts`.
    cx.hydrate("parent-cold", "Cold Paused Parent").await;
    cx.prompt("p-busy", "parent-cold", "Busy foreground work")
        .await;
    let _ = cx.wait_ack("p-busy").await;
    tokio::time::timeout(Duration::from_secs(5), started_rx)
        .await
        .expect("blocked turn did not start")
        .expect("started_tx dropped");

    cx.send(
        "inb-cold",
        "orchestration.child_completed",
        json!({
            "parentNodeId": "node-desktop-1",
            "parentSessionId": "parent-cold",
            "childSessionId": "child-paused-1",
            "childTitle": "Paused Child Worker",
            "sourceNodeId": "node-worker-7",
            "sourceSessionId": "child-paused-1",
            "status": "completed",
            "summary": "Cold-hydrated wakeup payload.",
            "completedAt": "2026-12-28T09:55:00Z",
            "notifyParentOnComplete": true
        }),
    )
    .await;
    let q_env = cx.wait_queue_len("parent-cold", 1).await;
    let q_op = q_env.payload["ops"]
        .as_array()
        .unwrap()
        .iter()
        .find(|op| op["op"] == "queue_replace")
        .unwrap();
    assert_eq!(
        q_op["queuedPrompts"][0]["isChildCompletionNotification"],
        json!(true),
        "queued child wakeup must serialize isChildCompletionNotification=true"
    );

    // Enqueue a SECOND opt-in child completion while still busy so cold-hydration covers
    // multi-item `[q_child1, q_child2]` pairing without prematurely injecting `q_child2`
    // into `q_child1`'s `<polyglot_handoff_context>`.
    cx.send(
        "inb-cold-2",
        "orchestration.child_completed",
        json!({
            "parentNodeId": "node-desktop-1",
            "parentSessionId": "parent-cold",
            "childSessionId": "child-paused-2",
            "childTitle": "Second Paused Child",
            "sourceNodeId": "node-worker-8",
            "sourceSessionId": "child-paused-2",
            "status": "completed",
            "summary": "Second queued child payload.",
            "completedAt": "2026-12-28T09:55:05Z",
            "notifyParentOnComplete": true
        }),
    )
    .await;
    let _ = cx.wait_queue_len("parent-cold", 2).await;

    // E-Stop cancel pauses the queue with both child completion wakeups preserved.
    cx.send(
        "estop-cold",
        "prompt.cancel",
        json!({ "sessionId": "parent-cold" }),
    )
    .await;
    let _ = cx.wait_ack("estop-cold").await;
    cx.wait_idle("parent-cold").await;

    // Snapshot state prior to simulated daemon restart.
    let snap_before = cx.snapshot("sub-cold-before", "parent-cold").await;
    let saved_entries = snap_before.payload["entries"].clone();
    let saved_queue = snap_before.payload["queuedPrompts"].clone();
    assert_eq!(snap_before.payload["isQueuePaused"], json!(true));
    assert_eq!(saved_queue[0]["isChildCompletionNotification"], json!(true));
    assert_eq!(saved_queue[1]["isChildCompletionNotification"], json!(true));
    cx.shutdown().await;

    // 2. Fresh engine cold-hydrates the persisted paused session + both queued child wakeups.
    let mut cx2 = Cx::new(None).await;
    cx2.factory
        .push_imm("acp-1", "Parent acknowledged first cold child.")
        .await;
    cx2.factory
        .push_imm("acp-1", "Parent acknowledged second cold child.")
        .await;
    cx2.send(
        "rehydrate-cold",
        "session.hydrate",
        json!({
            "sessionId": "parent-cold",
            "title": "Cold Paused Parent",
            "workspacePath": "/repo",
            "agentId": "agy",
            "entries": saved_entries,
            "queuedPrompts": saved_queue,
            "isQueuePaused": true,
            "queuePauseReason": "cancelled"
        }),
    )
    .await;
    let _ = cx2.wait_ack("rehydrate-cold").await;

    // Resume the queue; both wakeups must execute without emitting fake UserPrompts or bouncing
    // `orchestration.child_completed`, must preserve prior UserPrompt context ("Busy foreground
    // work") in handoff, and must not double-inject either active or still-queued ChildCompletion.
    cx2.send(
        "resume-p",
        "prompt.queue.control",
        json!({ "sessionId": "parent-cold", "action": "resume" }),
    )
    .await;
    let _ = cx2.wait_ack("resume-p").await;

    let mut bounced_child_events = 0usize;
    let mut idle_seen = 0usize;
    loop {
        let env = tokio::time::timeout(Duration::from_secs(5), cx2.rx.recv())
            .await
            .expect("timed out waiting for resumed parent idle")
            .expect("broadcast closed");
        if env.message_type == "orchestration.child_completed" {
            bounced_child_events += 1;
        }
        if is_idle_delta(&env, "parent-cold") {
            idle_seen += 1;
            if idle_seen == 2 {
                break;
            }
        }
    }
    assert_eq!(
        bounced_child_events, 0,
        "cold-hydrated child completion wakeups must preserve anti-loop guard"
    );

    let prompts = cx2.factory.prompts_for("acp-1").await;
    assert_eq!(prompts.len(), 2);
    assert!(prompts[0].contains("[Child session child-paused-1 (node-worker-7) completed]"));
    assert!(prompts[0].contains("Cold-hydrated wakeup payload."));
    // Prior user turn ("Busy foreground work") MUST be preserved in cold handoff context (P1-2).
    assert!(
        prompts[0].contains("<polyglot_handoff_context>")
            && prompts[0].contains("Busy foreground work"),
        "cold wakeup must preserve prior UserPrompt context in handoff: {}",
        prompts[0]
    );
    // Active wakeup's own ChildCompletion must appear exactly once, and the still-queued
    // second child completion must NOT leak into Turn 1's handoff (P2-1).
    assert_eq!(
        prompts[0].matches("Cold-hydrated wakeup payload.").count(),
        1,
        "active cold-hydrated wakeup must not double-inject its own ChildCompletion entry: {}",
        prompts[0]
    );
    assert!(
        !prompts[0].contains("Second queued child payload."),
        "still-queued second ChildCompletion must not leak into Turn 1 handoff: {}",
        prompts[0]
    );
    assert!(prompts[1].contains("[Child session child-paused-2 (node-worker-8) completed]"));
    assert!(prompts[1].contains("Second queued child payload."));
    assert!(
        !prompts[1].contains("<polyglot_handoff_context>"),
        "hot Turn 2 wakeup must not inject spurious handoff context: {}",
        prompts[1]
    );

    let snap_after = cx2.snapshot("sub-cold-after", "parent-cold").await;
    let entries_after = snap_after.payload["entries"].as_array().unwrap();
    let user_prompts: Vec<&Value> = entries_after
        .iter()
        .filter(|e| e["type"] == "user_prompt")
        .collect();
    assert_eq!(
        user_prompts.len(),
        1,
        "only the original foreground UserPrompt may exist (zero synthetic wakeup bubble): {entries_after:?}"
    );
    assert_eq!(user_prompts[0]["text"], "Busy foreground work");
    assert_eq!(
        entries_after
            .iter()
            .filter(|e| e["type"] == "child_completion")
            .count(),
        2
    );
    cx2.shutdown().await;
}

#[tokio::test]
async fn mid_turn_child_completion_after_streaming_chunk_does_not_poison_sync_watermark() {
    let mut cx = Cx::new(None).await;
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    cx.factory
        .push_stream_then_block("acp-1", "Part A ", "Part B", Some(started_tx), release_rx)
        .await;
    cx.factory
        .push_imm(
            "acp-1",
            "Parent handled mid-turn child without handoff echo.",
        )
        .await;

    cx.hydrate("parent-stream-cc", "Streaming Parent").await;
    cx.prompt("p1", "parent-stream-cc", "Stream initial answer")
        .await;
    let _ = cx.wait_ack("p1").await;
    tokio::time::timeout(Duration::from_secs(5), started_rx)
        .await
        .expect("streaming turn did not emit first chunk")
        .expect("started_tx dropped");
    // Wait until the engine reducer actually appends the streaming AssistantMessage so the
    // subsequent ChildCompletion lands strictly AFTER `msg_1` in `entries`.
    let _ = next_matching(&mut cx.rx, |e| {
        has_delta_op(e, "parent-stream-cc", |op| {
            op["op"] == "entry_append" && op["entry"]["type"] == "assistant_message"
        })
    })
    .await;

    // Opt-in child finishes mid-stream (`entries = [u1, msg_1, child_completion_3]`).
    cx.send(
        "inb-mid-stream",
        "orchestration.child_completed",
        json!({
            "parentNodeId": "node-desktop-1",
            "parentSessionId": "parent-stream-cc",
            "childSessionId": "child-mid-1",
            "childTitle": "Mid-Stream Worker",
            "sourceNodeId": "node-worker-5",
            "sourceSessionId": "child-mid-1",
            "status": "completed",
            "summary": "Mid-stream finding.",
            "completedAt": "2026-12-28T10:05:00Z",
            "notifyParentOnComplete": true
        }),
    )
    .await;
    let _ = cx.wait_queue_len("parent-stream-cc", 1).await;

    // Release Turn 1 to emit "Part B" into `msg_1` and settle, then auto-drain Turn 2 wakeup.
    let _ = release_tx.send(());
    cx.wait_idle("parent-stream-cc").await;
    cx.wait_idle("parent-stream-cc").await;

    let prompts = cx.factory.prompts_for("acp-1").await;
    assert_eq!(prompts.len(), 2);
    assert_eq!(prompts[0], "Stream initial answer");
    assert!(prompts[1].contains("[Child session child-mid-1 (node-worker-5) completed]"));
    assert!(prompts[1].contains("Mid-stream finding."));
    assert!(
        !prompts[1].contains("<polyglot_handoff_context>") && !prompts[1].contains("Part A"),
        "hot Turn 2 wakeup must not re-inject prior history from poisoned sync watermark: {}",
        prompts[1]
    );
    cx.shutdown().await;
}

#[tokio::test]
async fn child_completion_included_in_handoff_summary_without_double_injecting_active_wakeup() {
    let mut cx = Cx::new(None).await;
    // Parent turn 1 (hot agy), turn 2 (hot agy child wakeup), turn 3 (codex after switch).
    cx.factory.push_imm("acp-1", "Parent initial ack.").await;
    cx.factory
        .push_imm("acp-1", "Parent absorbed child finding.")
        .await;
    cx.factory
        .push_imm("acp-2", "Codex saw historical child completion.")
        .await;

    cx.hydrate("parent-handoff", "Handoff Parent").await;
    cx.prompt("p1", "parent-handoff", "Kick off work").await;
    let _ = cx.wait_ack("p1").await;
    cx.wait_idle("parent-handoff").await;

    // Deliver opt-in child completion while parent is idle and hot on `acp-1`.
    cx.send(
        "inb-handoff",
        "orchestration.child_completed",
        json!({
            "parentNodeId": "node-desktop-1",
            "parentSessionId": "parent-handoff",
            "childSessionId": "child-research-1",
            "childTitle": "Benchmark Worker",
            "sourceNodeId": "node-worker-3",
            "sourceSessionId": "child-research-1",
            "status": "completed",
            "summary": "Latency dropped from 120ms to 18ms.",
            "completedAt": "2026-12-28T10:00:00Z",
            "notifyParentOnComplete": true
        }),
    )
    .await;
    cx.wait_idle("parent-handoff").await;

    let agy_prompts = cx.factory.prompts_for("acp-1").await;
    assert_eq!(agy_prompts.len(), 2);
    assert!(agy_prompts[1].contains("Latency dropped from 120ms to 18ms."));
    assert!(
        !agy_prompts[1].contains("<polyglot_handoff_context>"),
        "hot wakeup must not duplicate ChildCompletion in handoff context: {}",
        agy_prompts[1]
    );

    // Switch provider to `codex` and send a normal follow-up; handoff summary must carry
    // the historical ChildCompletion finding across provider boundaries.
    cx.send(
        "sw-codex",
        "session.switch_provider",
        json!({ "sessionId": "parent-handoff", "targetAgentId": "codex" }),
    )
    .await;
    let _ = cx.wait_ack("sw-codex").await;

    cx.prompt("p2", "parent-handoff", "Summarize benchmark results")
        .await;
    let _ = cx.wait_ack("p2").await;
    cx.wait_idle("parent-handoff").await;

    let codex_prompts = cx.factory.prompts_for("acp-2").await;
    assert_eq!(codex_prompts.len(), 1);
    assert!(
        codex_prompts[0].contains("<polyglot_handoff_context>"),
        "provider switch must inject handoff context: {}",
        codex_prompts[0]
    );
    assert!(
        codex_prompts[0].contains("Benchmark Worker"),
        "handoff summary must preserve historical ChildCompletion title: {}",
        codex_prompts[0]
    );
    assert!(
        codex_prompts[0].contains("Latency dropped from 120ms to 18ms."),
        "handoff summary must preserve historical ChildCompletion summary: {}",
        codex_prompts[0]
    );
    cx.shutdown().await;
}

/// Deterministic scripted action executed when the child receives `session/compact`.
enum CompactAction {
    /// Wait for `release_rx`, then reply `Ok({ summary })` and drop `context_used` to 35k.
    CompleteOnRelease {
        started_tx: oneshot::Sender<()>,
        release_rx: oneshot::Receiver<()>,
        summary: String,
    },
    /// Wait for `session/cancel` (after signaling `started_tx`) and fail/cancel cleanly.
    CancelOnSignal { started_tx: oneshot::Sender<()> },
    /// Ignore `session/cancel` and reply `Ok({ summary })` once `release_rx` fires (tests
    /// cancel-vs-completion race inside `cancel_grace`).
    CompleteIgnoringCancel {
        started_tx: oneshot::Sender<()>,
        release_rx: oneshot::Receiver<()>,
        summary: String,
    },
    /// Reply with a JSON-RPC error immediately (or after `started_tx`).
    RpcError(String),
    /// Signal `started_tx`, then drop the transport writer to trigger `PeerEvent::Closed`.
    DropTransport {
        started_tx: oneshot::Sender<()>,
        release_rx: oneshot::Receiver<()>,
    },
    /// Signal `started_tx`, wait for `session/cancel`, then immediately drop the transport writer
    /// to exercise the `PeerEvent::Closed` vs `finish_compaction_settlement` lock race.
    DropTransportOnCancel { started_tx: oneshot::Sender<()> },
}

/// Deterministic outcome for a post-compaction continuation (or steered) turn on the child.
enum ContinuationOutcome {
    Reply(String),
    RpcError(String),
    /// Simulates a second mid-turn auto-compaction trigger (streak > 1) at a tool boundary.
    MidTurnCompactBoundary {
        tool_call_id: String,
        usage_used: u64,
        tool_started: oneshot::Sender<()>,
        tool_finish: oneshot::Receiver<()>,
    },
}

struct MidTurnCompactChildFactory {
    next_sid: AtomicUsize,
    child_turn_counter: Arc<AtomicUsize>,
    /// Scripted `session/compact` actions popped FIFO for child connections.
    compact_actions: Arc<Mutex<std::collections::VecDeque<CompactAction>>>,
    /// Scripted follow-up `session/prompt` outcomes popped FIFO for child connections.
    continuation_outcomes: Arc<Mutex<std::collections::VecDeque<ContinuationOutcome>>>,
    tool_started: Arc<Mutex<Option<oneshot::Sender<()>>>>,
    tool_finish: Arc<Mutex<Option<oneshot::Receiver<()>>>>,
    child_prompts: Arc<Mutex<Vec<String>>>,
    parent_prompts: Arc<Mutex<Vec<String>>>,
    compact_calls: Arc<AtomicUsize>,
}

impl MidTurnCompactChildFactory {
    fn new(
        compact_action: CompactAction,
        continuation_outcome: Option<ContinuationOutcome>,
        tool_started: oneshot::Sender<()>,
        tool_finish: oneshot::Receiver<()>,
    ) -> Self {
        Self::with_scripts(
            vec![compact_action],
            continuation_outcome.into_iter().collect(),
            tool_started,
            tool_finish,
        )
    }

    fn with_scripts(
        compact_actions: Vec<CompactAction>,
        continuation_outcomes: Vec<ContinuationOutcome>,
        tool_started: oneshot::Sender<()>,
        tool_finish: oneshot::Receiver<()>,
    ) -> Self {
        Self {
            next_sid: AtomicUsize::new(1),
            child_turn_counter: Arc::new(AtomicUsize::new(0)),
            compact_actions: Arc::new(Mutex::new(compact_actions.into())),
            continuation_outcomes: Arc::new(Mutex::new(continuation_outcomes.into())),
            tool_started: Arc::new(Mutex::new(Some(tool_started))),
            tool_finish: Arc::new(Mutex::new(Some(tool_finish))),
            child_prompts: Arc::new(Mutex::new(Vec::new())),
            parent_prompts: Arc::new(Mutex::new(Vec::new())),
            compact_calls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

/// Spawns a broadcast watcher that collects every `orchestration.child_completed` envelope
/// and drains any remaining buffered messages upon stop so no event is dropped in a select tie.
fn spawn_child_completed_collector(
    engine: &AcpdEngine,
) -> (oneshot::Sender<()>, tokio::task::JoinHandle<Vec<Envelope>>) {
    let mut watch_rx = engine.subscribe_events();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        let mut events = Vec::new();
        loop {
            tokio::select! {
                _ = &mut stop_rx => {
                    loop {
                        match watch_rx.try_recv() {
                            Ok(env) if env.message_type == "orchestration.child_completed" => {
                                events.push(env);
                            }
                            Ok(_) | Err(broadcast::error::TryRecvError::Lagged(_)) => {}
                            Err(
                                broadcast::error::TryRecvError::Empty
                                | broadcast::error::TryRecvError::Closed,
                            ) => break,
                        }
                    }
                    break;
                }
                res = watch_rx.recv() => match res {
                    Ok(env) if env.message_type == "orchestration.child_completed" => {
                        events.push(env);
                    }
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(_) => break,
                }
            }
        }
        events
    });
    (stop_tx, handle)
}

impl AgentTransportFactory for MidTurnCompactChildFactory {
    fn connect<'a>(
        &'a self,
        _manifest: &'a ProviderManifest,
        working_dir: &'a str,
        _env_overrides: &'a BTreeMap<String, String>,
    ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
        let conn_idx = self.next_sid.fetch_add(1, Ordering::SeqCst);
        let acp_sid = format!("acp-mc-{conn_idx}");
        let is_child_conn = working_dir == "/repo-child";
        let turn_counter = Arc::clone(&self.child_turn_counter);
        let compact_actions = Arc::clone(&self.compact_actions);
        let continuation_outcomes = Arc::clone(&self.continuation_outcomes);
        let tool_started = Arc::clone(&self.tool_started);
        let tool_finish = Arc::clone(&self.tool_finish);
        let child_prompts = Arc::clone(&self.child_prompts);
        let parent_prompts = Arc::clone(&self.parent_prompts);
        let compact_calls = Arc::clone(&self.compact_calls);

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
                                            "loadSession": false,
                                            "sessionCapabilities": { "compact": {} }
                                        },
                                        "agentInfo": { "name": "MidTurnCompactMock", "version": "1.0.0" }
                                    }
                                })],
                            )
                            .await;
                        }
                        Some("session/new") => {
                            write_frames(
                                &writer,
                                &[json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "sessionId": acp_sid }
                                })],
                            )
                            .await;
                        }
                        Some("session/cancel") => {
                            if let Some(tx) = cancel_slot.lock().await.take() {
                                let _ = tx.send(());
                            }
                        }
                        Some("session/compact") => {
                            compact_calls.fetch_add(1, Ordering::SeqCst);
                            let action = compact_actions.lock().await.pop_front();
                            let (w, sid, fid, cslot) = (
                                Arc::clone(&writer),
                                acp_sid.clone(),
                                frame.id.clone(),
                                Arc::clone(&cancel_slot),
                            );
                            tokio::spawn(async move {
                                match action {
                                    Some(CompactAction::CompleteOnRelease {
                                        started_tx,
                                        release_rx,
                                        summary,
                                    }) => {
                                        let _ = started_tx.send(());
                                        let _ = release_rx.await;
                                        write_frames(
                                            &w,
                                            &[
                                                update_frame(
                                                    &sid,
                                                    json!({
                                                        "sessionUpdate": "usage_update",
                                                        "used": 35_000,
                                                        "size": 1_000_000
                                                    }),
                                                ),
                                                json!({
                                                    "jsonrpc": "2.0",
                                                    "id": fid,
                                                    "result": { "summary": summary }
                                                }),
                                            ],
                                        )
                                        .await;
                                    }
                                    Some(CompactAction::CancelOnSignal { started_tx }) => {
                                        let (c_tx, c_rx) = oneshot::channel();
                                        *cslot.lock().await = Some(c_tx);
                                        let _ = started_tx.send(());
                                        let _ = c_rx.await;
                                        write_frames(
                                            &w,
                                            &[json!({
                                                "jsonrpc": "2.0",
                                                "id": fid,
                                                "error": { "code": -32800, "message": "compaction cancelled" }
                                            })],
                                        )
                                        .await;
                                    }
                                    Some(CompactAction::CompleteIgnoringCancel {
                                        started_tx,
                                        release_rx,
                                        summary,
                                    }) => {
                                        let _ = started_tx.send(());
                                        let _ = release_rx.await;
                                        write_frames(
                                            &w,
                                            &[json!({
                                                "jsonrpc": "2.0",
                                                "id": fid,
                                                "result": { "summary": summary }
                                            })],
                                        )
                                        .await;
                                    }
                                    Some(CompactAction::RpcError(msg)) => {
                                        write_frames(
                                            &w,
                                            &[json!({
                                                "jsonrpc": "2.0",
                                                "id": fid,
                                                "error": { "code": -32000, "message": msg }
                                            })],
                                        )
                                        .await;
                                    }
                                    Some(CompactAction::DropTransport {
                                        started_tx,
                                        release_rx,
                                    }) => {
                                        let _ = started_tx.send(());
                                        let _ = release_rx.await;
                                        *w.lock().await = None;
                                    }
                                    Some(CompactAction::DropTransportOnCancel { started_tx }) => {
                                        let (c_tx, c_rx) = oneshot::channel();
                                        *cslot.lock().await = Some(c_tx);
                                        let _ = started_tx.send(());
                                        let _ = c_rx.await;
                                        *w.lock().await = None;
                                    }
                                    None => {
                                        write_frames(
                                            &w,
                                            &[json!({
                                                "jsonrpc": "2.0",
                                                "id": fid,
                                                "result": { "summary": "default compact" }
                                            })],
                                        )
                                        .await;
                                    }
                                }
                            });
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

                            if !is_child_conn {
                                parent_prompts.lock().await.push(prompt_text);
                                write_frames(
                                    &writer,
                                    &[
                                        text_chunk(&acp_sid, "Parent acknowledged child callback."),
                                        prompt_result(&frame.id, "end_turn"),
                                    ],
                                )
                                .await;
                                continue;
                            }

                            child_prompts.lock().await.push(prompt_text);
                            let turn = turn_counter.fetch_add(1, Ordering::SeqCst) + 1;
                            let (w, sid, fid, cslot) = (
                                Arc::clone(&writer),
                                acp_sid.clone(),
                                frame.id.clone(),
                                Arc::clone(&cancel_slot),
                            );
                            if turn == 1 {
                                let started = tool_started.lock().await.take();
                                let finish = tool_finish.lock().await.take();
                                tokio::spawn(async move {
                                    let (c_tx, c_rx) = oneshot::channel();
                                    *cslot.lock().await = Some(c_tx);
                                    write_frames(
                                        &w,
                                        &[
                                            text_chunk(
                                                &sid,
                                                "Pre-compaction partial note that must not win.",
                                            ),
                                            update_frame(
                                                &sid,
                                                json!({
                                                    "sessionUpdate": "usage_update",
                                                    "used": 250_000,
                                                    "size": 1_000_000
                                                }),
                                            ),
                                            update_frame(
                                                &sid,
                                                json!({
                                                    "sessionUpdate": "tool_call",
                                                    "toolCallId": "tc-mc-1",
                                                    "title": "Read large repo",
                                                    "kind": "read",
                                                    "status": "in_progress"
                                                }),
                                            ),
                                        ],
                                    )
                                    .await;
                                    if let Some(tx) = started {
                                        let _ = tx.send(());
                                    }
                                    if let Some(rx) = finish {
                                        let _ = rx.await;
                                    }
                                    write_frames(
                                        &w,
                                        &[update_frame(
                                            &sid,
                                            json!({
                                                "sessionUpdate": "tool_call_update",
                                                "toolCallId": "tc-mc-1",
                                                "status": "completed"
                                            }),
                                        )],
                                    )
                                    .await;
                                    let _ = c_rx.await;
                                    write_frames(&w, &[prompt_result(&fid, "cancelled")]).await;
                                });
                            } else {
                                let cont = continuation_outcomes.lock().await.pop_front();
                                tokio::spawn(async move {
                                    match cont {
                                        Some(ContinuationOutcome::Reply(reply)) => {
                                            write_frames(
                                                &w,
                                                &[
                                                    text_chunk(&sid, &reply),
                                                    prompt_result(&fid, "end_turn"),
                                                ],
                                            )
                                            .await;
                                        }
                                        Some(ContinuationOutcome::RpcError(msg)) => {
                                            write_frames(
                                                &w,
                                                &[json!({
                                                    "jsonrpc": "2.0",
                                                    "id": fid,
                                                    "error": { "code": -32000, "message": msg }
                                                })],
                                            )
                                            .await;
                                        }
                                        Some(ContinuationOutcome::MidTurnCompactBoundary {
                                            tool_call_id,
                                            usage_used,
                                            tool_started,
                                            tool_finish,
                                        }) => {
                                            let (c_tx, c_rx) = oneshot::channel();
                                            *cslot.lock().await = Some(c_tx);
                                            write_frames(
                                                &w,
                                                &[
                                                    text_chunk(
                                                        &sid,
                                                        "Intermediate pass note that must not win.",
                                                    ),
                                                    update_frame(
                                                        &sid,
                                                        json!({
                                                            "sessionUpdate": "usage_update",
                                                            "used": usage_used,
                                                            "size": 1_000_000
                                                        }),
                                                    ),
                                                    update_frame(
                                                        &sid,
                                                        json!({
                                                            "sessionUpdate": "tool_call",
                                                            "toolCallId": tool_call_id,
                                                            "title": "Second large scan",
                                                            "kind": "read",
                                                            "status": "in_progress"
                                                        }),
                                                    ),
                                                ],
                                            )
                                            .await;
                                            let _ = tool_started.send(());
                                            let _ = tool_finish.await;
                                            write_frames(
                                                &w,
                                                &[update_frame(
                                                    &sid,
                                                    json!({
                                                        "sessionUpdate": "tool_call_update",
                                                        "toolCallId": tool_call_id,
                                                        "status": "completed"
                                                    }),
                                                )],
                                            )
                                            .await;
                                            let _ = c_rx.await;
                                            write_frames(&w, &[prompt_result(&fid, "cancelled")])
                                                .await;
                                        }
                                        None => {
                                            write_frames(
                                                &w,
                                                &[
                                                    text_chunk(&sid, "Unexpected extra turn."),
                                                    prompt_result(&fid, "end_turn"),
                                                ],
                                            )
                                            .await;
                                        }
                                    }
                                });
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

async fn setup_mid_turn_compact_child_engine(
    factory: Arc<MidTurnCompactChildFactory>,
) -> (AcpdEngine, broadcast::Receiver<Envelope>, String) {
    let mut runtime = crate::config::RuntimeConfig::default();
    runtime.timeouts.mid_turn_auto_compact_grace = Duration::from_millis(20);
    runtime.timeouts.cancel_grace = Duration::from_millis(80);
    let mut manifest = fake_manifest("codex");
    manifest.extensions.compaction.rpc_method = Some("session/compact".to_string());
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-desktop-1".into(),
            node_name: "Test Node".into(),
            node_kind: NodeKind::Desktop,
            providers_dir: None,
            manifests: vec![manifest],
            coalesce_window_ms: 1,
            runtime,
            ..EngineConfig::default()
        },
        factory,
    )
    .await
    .expect("create mid-turn compact test engine");
    let mut rx = engine.subscribe_events();

    engine
        .handle_envelope(Envelope::new(
            "hyd-parent",
            "session.hydrate",
            "2026-12-28T11:00:00Z",
            json!({
                "sessionId": "parent-mc",
                "title": "Parent Orchestrator",
                "workspacePath": "/repo-parent",
                "agentId": "codex"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("hyd-parent")
    })
    .await;

    // Create child with `notifyParentOnComplete: false` at session level and over-budget
    // Track 2 policy, then dispatch via `orchestration.send_to_session` with per-turn
    // `notifyParentOnComplete: true` so we also verify per-turn callback metadata survives
    // mid-turn auto-compaction verbatim.
    engine
        .handle_envelope(Envelope::new(
            "mk-child",
            "session.create",
            "2026-12-28T11:00:01Z",
            json!({
                "sessionId": "child-mc",
                "title": "Compactable Child",
                "workspacePath": "/repo-child",
                "agentId": "codex",
                "parentSessionId": "parent-mc",
                "compactionPolicy": {
                    "postTurnAutoCompact": true,
                    "budgetTokens": 200_000,
                    "forwardNativeEnv": false
                }
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("mk-child")
    })
    .await;

    engine
        .handle_envelope(Envelope::new(
            "disp-child",
            "orchestration.send_to_session",
            "2026-12-28T11:00:02Z",
            json!({
                "callerNodeId": "node-desktop-1",
                "callerSessionId": "parent-mc",
                "sessionId": "child-mc",
                "prompt": "Audit the whole codebase",
                "notifyParentOnComplete": true
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("disp-child")
    })
    .await;

    (engine, rx, "child-mc".to_string())
}

/// Regression ①: Mid-turn auto-compaction -> auto-continue -> final `EndTurn` MUST emit
/// ZERO premature `orchestration.child_completed(cancelled)` events, keep parent `backgroundTasks`
/// active across compaction, preserve per-turn `notifyParentOnComplete: true`, and emit EXACTLY 1
/// final `completed` callback carrying the post-compaction continuation summary.
#[tokio::test]
async fn mid_turn_auto_compaction_preserves_child_callback_through_auto_continue_to_completion() {
    let (tool_started_tx, tool_started_rx) = oneshot::channel();
    let (tool_finish_tx, tool_finish_rx) = oneshot::channel();
    let (compact_started_tx, compact_started_rx) = oneshot::channel();
    let (compact_release_tx, compact_release_rx) = oneshot::channel();

    let factory = Arc::new(MidTurnCompactChildFactory::new(
        CompactAction::CompleteOnRelease {
            started_tx: compact_started_tx,
            release_rx: compact_release_rx,
            summary: "Compacted 250k -> 35k.".into(),
        },
        Some(ContinuationOutcome::Reply(
            "Final post-compaction audit result.".into(),
        )),
        tool_started_tx,
        tool_finish_rx,
    ));

    let (engine, mut rx, child_id) =
        setup_mid_turn_compact_child_engine(Arc::clone(&factory)).await;

    // Collect EVERY `orchestration.child_completed` emitted during the full lifecycle.
    let (stop_watch_tx, collector) = spawn_child_completed_collector(&engine);

    tokio::time::timeout(Duration::from_secs(5), tool_started_rx)
        .await
        .expect("child tool started")
        .expect("tool_started_tx dropped");
    // Wait until the engine has observed the foreground tool call before completing it.
    let _ = next_matching(&mut rx, |e| {
        has_delta_op(e, &child_id, |op| {
            op["op"] == "entry_append" && op["entry"]["type"] == "tool_call"
        })
    })
    .await;
    let _ = tool_finish_tx.send(());

    // Wait until mid-turn auto-compaction RPC is actively executing.
    tokio::time::timeout(Duration::from_secs(5), compact_started_rx)
        .await
        .expect("mid-turn compaction started")
        .expect("compact_started_tx dropped");

    // While compaction is in progress, parent MUST still track child as running (zero premature settlement).
    engine
        .handle_envelope(Envelope::new(
            "sub-parent-mid",
            "session.subscribe",
            "2026-12-28T11:00:05Z",
            json!({ "sessionId": "parent-mc" }),
        ))
        .await;
    let mid_snap = next_matching(&mut rx, |e| {
        e.message_type == "session.snapshot"
            && e.correlation_id.as_deref() == Some("sub-parent-mid")
    })
    .await;
    assert_eq!(
        arr_len(&mid_snap.payload["backgroundTasks"]),
        1,
        "parent backgroundTasks must remain active during child mid-turn compaction"
    );
    assert_eq!(mid_snap.payload["backgroundTasks"][0]["id"], child_id);

    // Release compaction -> auto-continue runs -> child completes -> parent wakes and settles Idle.
    let _ = compact_release_tx.send(());
    let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-mc")).await;

    let _ = stop_watch_tx.send(());
    let child_events = collector.await.expect("collector joined");
    assert_eq!(
        child_events.len(),
        1,
        "expected exactly 1 terminal orchestration.child_completed (0 premature cancelled): {child_events:?}"
    );
    let ev = &child_events[0].payload;
    assert_eq!(ev["childSessionId"], child_id);
    assert_eq!(ev["parentSessionId"], "parent-mc");
    assert_eq!(ev["parentNodeId"], "node-desktop-1");
    assert_eq!(ev["status"], "completed");
    assert_eq!(ev["notifyParentOnComplete"], true);
    assert_eq!(ev["summary"], "Final post-compaction audit result.");

    // Verify child ran 2 prompts (original + silent continuation) and parent woke once with final summary.
    assert_eq!(factory.compact_calls.load(Ordering::SeqCst), 1);
    assert_eq!(factory.child_prompts.lock().await.len(), 2);
    let parent_prompts = factory.parent_prompts.lock().await.clone();
    assert_eq!(parent_prompts.len(), 1);
    assert!(
        parent_prompts[0].contains("Final post-compaction audit result."),
        "parent wakeup must carry post-compaction summary: {}",
        parent_prompts[0]
    );

    engine
        .handle_envelope(Envelope::new(
            "sub-parent-end",
            "session.subscribe",
            "2026-12-28T11:00:10Z",
            json!({ "sessionId": "parent-mc" }),
        ))
        .await;
    let end_snap = next_matching(&mut rx, |e| {
        e.message_type == "session.snapshot"
            && e.correlation_id.as_deref() == Some("sub-parent-end")
    })
    .await;
    assert_eq!(arr_len(&end_snap.payload["backgroundTasks"]), 0);
    let cc_entries: Vec<&Value> = end_snap.payload["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "child_completion")
        .collect();
    assert_eq!(cc_entries.len(), 1);
    assert_eq!(cc_entries[0]["status"], "completed");
    assert_eq!(
        cc_entries[0]["summary"],
        "Final post-compaction audit result."
    );
    engine.shutdown().await;
}

/// Regression ②: Explicit user `prompt.cancel` during mid-turn auto-compaction MUST suppress
/// auto-continuation and emit EXACTLY 1 `orchestration.child_completed(cancelled)` — both when
/// upstream honors `session/cancel` AND when upstream races a `Completed` compaction reply
/// within `cancel_grace`.
#[tokio::test]
async fn mid_turn_auto_compaction_explicit_user_cancel_emits_single_cancelled_callback() {
    // Sub-case A: upstream honors cancel during compaction.
    {
        let (tool_started_tx, tool_started_rx) = oneshot::channel();
        let (tool_finish_tx, tool_finish_rx) = oneshot::channel();
        let (compact_started_tx, compact_started_rx) = oneshot::channel();

        let factory = Arc::new(MidTurnCompactChildFactory::new(
            CompactAction::CancelOnSignal {
                started_tx: compact_started_tx,
            },
            None,
            tool_started_tx,
            tool_finish_rx,
        ));
        let (engine, mut rx, child_id) =
            setup_mid_turn_compact_child_engine(Arc::clone(&factory)).await;

        let (stop_watch_tx, collector) = spawn_child_completed_collector(&engine);

        tokio::time::timeout(Duration::from_secs(5), tool_started_rx)
            .await
            .expect("tool started")
            .expect("tool_started_tx");
        let _ = next_matching(&mut rx, |e| {
            has_delta_op(e, &child_id, |op| {
                op["op"] == "entry_append" && op["entry"]["type"] == "tool_call"
            })
        })
        .await;
        let _ = tool_finish_tx.send(());

        tokio::time::timeout(Duration::from_secs(5), compact_started_rx)
            .await
            .expect("compact started")
            .expect("compact_started_tx");

        engine
            .handle_envelope(Envelope::new(
                "user-cancel-compact",
                "prompt.cancel",
                "2026-12-28T11:01:00Z",
                json!({ "sessionId": child_id }),
            ))
            .await;
        let _ = next_matching(&mut rx, |e| {
            e.message_type == "ack" && e.correlation_id.as_deref() == Some("user-cancel-compact")
        })
        .await;
        // Wait for parent wakeup (opt-in cancelled notification) to finish cleanly.
        let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-mc")).await;

        let _ = stop_watch_tx.send(());
        let events = collector.await.expect("collector");
        assert_eq!(
            events.len(),
            1,
            "expected exactly 1 cancelled callback during compaction cancel: {events:?}"
        );
        assert_eq!(events[0].payload["status"], "cancelled");
        assert_eq!(events[0].payload["notifyParentOnComplete"], true);
        assert_eq!(
            factory.child_prompts.lock().await.len(),
            1,
            "auto-continue must never dispatch after explicit user cancel"
        );
        engine.shutdown().await;
    }

    // Sub-case B: user sends `prompt.cancel` while compaction RPC ignores cancel and returns `Ok`
    // within `cancel_grace`; compaction entry records completed, but auto-continue MUST still be
    // suppressed and exactly 1 `cancelled` callback emitted.
    {
        let (tool_started_tx, tool_started_rx) = oneshot::channel();
        let (tool_finish_tx, tool_finish_rx) = oneshot::channel();
        let (compact_started_tx, compact_started_rx) = oneshot::channel();
        let (compact_release_tx, compact_release_rx) = oneshot::channel();

        let factory = Arc::new(MidTurnCompactChildFactory::new(
            CompactAction::CompleteIgnoringCancel {
                started_tx: compact_started_tx,
                release_rx: compact_release_rx,
                summary: "Raced compact ok.".into(),
            },
            None,
            tool_started_tx,
            tool_finish_rx,
        ));
        let (engine, mut rx, child_id) =
            setup_mid_turn_compact_child_engine(Arc::clone(&factory)).await;

        let (stop_watch_tx, collector) = spawn_child_completed_collector(&engine);

        tokio::time::timeout(Duration::from_secs(5), tool_started_rx)
            .await
            .expect("tool started")
            .expect("tool_started_tx");
        let _ = next_matching(&mut rx, |e| {
            has_delta_op(e, &child_id, |op| {
                op["op"] == "entry_append" && op["entry"]["type"] == "tool_call"
            })
        })
        .await;
        let _ = tool_finish_tx.send(());

        tokio::time::timeout(Duration::from_secs(5), compact_started_rx)
            .await
            .expect("compact started")
            .expect("compact_started_tx");

        engine
            .handle_envelope(Envelope::new(
                "user-cancel-race",
                "prompt.cancel",
                "2026-12-28T11:02:00Z",
                json!({ "sessionId": child_id }),
            ))
            .await;
        let _ = next_matching(&mut rx, |e| {
            e.message_type == "ack" && e.correlation_id.as_deref() == Some("user-cancel-race")
        })
        .await;
        // Release the compaction RPC inside `cancel_grace`.
        let _ = compact_release_tx.send(());
        let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-mc")).await;

        let _ = stop_watch_tx.send(());
        let events = collector.await.expect("collector");
        assert_eq!(
            events.len(),
            1,
            "expected exactly 1 cancelled callback on cancel-vs-compact race: {events:?}"
        );
        assert_eq!(events[0].payload["status"], "cancelled");
        assert_eq!(
            factory.child_prompts.lock().await.len(),
            1,
            "auto-continue must stay suppressed when user cancelled during compaction"
        );
        engine.shutdown().await;
    }
}

/// Regression ③: Failure boundaries across mid-turn auto-compaction & continuation:
/// (A) Compaction succeeds -> continuation turn RPC fails -> exactly 1 `failed`;
/// (B) Compaction RPC fails -> fail-open continuation also fails -> exactly 1 `failed`;
/// (C) Transport EOF (`PeerEvent::Closed`) during compaction -> exactly 1 `failed`;
/// (D) Compaction RPC fails -> fail-open continuation succeeds -> 0 premature `cancelled`/`failed`,
///     exactly 1 `completed` with the final continuation summary.
#[tokio::test]
async fn mid_turn_auto_compaction_and_continuation_failures_emit_exact_terminal_callback() {
    // (A) Compaction succeeds -> continuation turn RPC error -> exactly 1 `failed`.
    {
        let (tool_started_tx, tool_started_rx) = oneshot::channel();
        let (tool_finish_tx, tool_finish_rx) = oneshot::channel();
        let (compact_started_tx, compact_started_rx) = oneshot::channel();
        let (compact_release_tx, compact_release_rx) = oneshot::channel();
        let factory = Arc::new(MidTurnCompactChildFactory::new(
            CompactAction::CompleteOnRelease {
                started_tx: compact_started_tx,
                release_rx: compact_release_rx,
                summary: "Compacted ok.".into(),
            },
            Some(ContinuationOutcome::RpcError(
                "continuation upstream error".into(),
            )),
            tool_started_tx,
            tool_finish_rx,
        ));
        let (engine, mut rx, child_id) =
            setup_mid_turn_compact_child_engine(Arc::clone(&factory)).await;

        let (stop_watch_tx, collector) = spawn_child_completed_collector(&engine);

        tokio::time::timeout(Duration::from_secs(5), tool_started_rx)
            .await
            .expect("tool started")
            .expect("tool_started_tx");
        let _ = next_matching(&mut rx, |e| {
            has_delta_op(e, &child_id, |op| {
                op["op"] == "entry_append" && op["entry"]["type"] == "tool_call"
            })
        })
        .await;
        let _ = tool_finish_tx.send(());
        tokio::time::timeout(Duration::from_secs(5), compact_started_rx)
            .await
            .expect("compact started")
            .expect("compact_started_tx");
        let _ = compact_release_tx.send(());

        let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-mc")).await;
        let _ = stop_watch_tx.send(());
        let events = collector.await.expect("collector");
        assert_eq!(
            events.len(),
            1,
            "expected exactly 1 failed callback: {events:?}"
        );
        assert_eq!(events[0].payload["status"], "failed");
        assert!(events[0].payload["summary"]
            .as_str()
            .unwrap()
            .contains("continuation upstream error"));
        assert_eq!(factory.child_prompts.lock().await.len(), 2);
        engine.shutdown().await;
    }

    // (B) Compaction RPC fails -> fail-open continuation ALSO fails -> exactly 1 `failed`.
    {
        let (tool_started_tx, tool_started_rx) = oneshot::channel();
        let (tool_finish_tx, tool_finish_rx) = oneshot::channel();
        let factory = Arc::new(MidTurnCompactChildFactory::new(
            CompactAction::RpcError("compact backend 500".into()),
            Some(ContinuationOutcome::RpcError("post-failopen error".into())),
            tool_started_tx,
            tool_finish_rx,
        ));
        let (engine, mut rx, child_id) =
            setup_mid_turn_compact_child_engine(Arc::clone(&factory)).await;

        let (stop_watch_tx, collector) = spawn_child_completed_collector(&engine);

        tokio::time::timeout(Duration::from_secs(5), tool_started_rx)
            .await
            .expect("tool started")
            .expect("tool_started_tx");
        let _ = next_matching(&mut rx, |e| {
            has_delta_op(e, &child_id, |op| {
                op["op"] == "entry_append" && op["entry"]["type"] == "tool_call"
            })
        })
        .await;
        let _ = tool_finish_tx.send(());

        let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-mc")).await;
        let _ = stop_watch_tx.send(());
        let events = collector.await.expect("collector");
        assert_eq!(
            events.len(),
            1,
            "expected exactly 1 failed callback: {events:?}"
        );
        assert_eq!(events[0].payload["status"], "failed");
        assert!(events[0].payload["summary"]
            .as_str()
            .unwrap()
            .contains("post-failopen error"));
        assert_eq!(factory.child_prompts.lock().await.len(), 2);
        engine.shutdown().await;
    }

    // (C) Transport EOF (`PeerEvent::Closed`) during mid-turn compaction -> exactly 1 `failed`.
    {
        let (tool_started_tx, tool_started_rx) = oneshot::channel();
        let (tool_finish_tx, tool_finish_rx) = oneshot::channel();
        let (compact_started_tx, compact_started_rx) = oneshot::channel();
        let (compact_release_tx, compact_release_rx) = oneshot::channel();
        let factory = Arc::new(MidTurnCompactChildFactory::new(
            CompactAction::DropTransport {
                started_tx: compact_started_tx,
                release_rx: compact_release_rx,
            },
            None,
            tool_started_tx,
            tool_finish_rx,
        ));
        let (engine, mut rx, child_id) =
            setup_mid_turn_compact_child_engine(Arc::clone(&factory)).await;

        let (stop_watch_tx, collector) = spawn_child_completed_collector(&engine);

        tokio::time::timeout(Duration::from_secs(5), tool_started_rx)
            .await
            .expect("tool started")
            .expect("tool_started_tx");
        let _ = next_matching(&mut rx, |e| {
            has_delta_op(e, &child_id, |op| {
                op["op"] == "entry_append" && op["entry"]["type"] == "tool_call"
            })
        })
        .await;
        let _ = tool_finish_tx.send(());
        tokio::time::timeout(Duration::from_secs(5), compact_started_rx)
            .await
            .expect("compact started")
            .expect("compact_started_tx");
        let _ = compact_release_tx.send(());

        let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-mc")).await;
        let _ = stop_watch_tx.send(());
        let events = collector.await.expect("collector");
        assert_eq!(
            events.len(),
            1,
            "expected exactly 1 failed callback on EOF: {events:?}"
        );
        assert_eq!(events[0].payload["status"], "failed");
        assert!(events[0].payload["summary"]
            .as_str()
            .unwrap()
            .contains("closed unexpectedly"));
        assert_eq!(factory.child_prompts.lock().await.len(), 1);
        engine.shutdown().await;
    }

    // (D) Compaction RPC fails -> fail-open continuation SUCCEEDS -> 0 premature callbacks,
    //     exactly 1 `completed` with final summary.
    {
        let (tool_started_tx, tool_started_rx) = oneshot::channel();
        let (tool_finish_tx, tool_finish_rx) = oneshot::channel();
        let factory = Arc::new(MidTurnCompactChildFactory::new(
            CompactAction::RpcError("multimodal compact rejected".into()),
            Some(ContinuationOutcome::Reply(
                "Recovered after failed compact.".into(),
            )),
            tool_started_tx,
            tool_finish_rx,
        ));
        let (engine, mut rx, child_id) =
            setup_mid_turn_compact_child_engine(Arc::clone(&factory)).await;

        let (stop_watch_tx, collector) = spawn_child_completed_collector(&engine);

        tokio::time::timeout(Duration::from_secs(5), tool_started_rx)
            .await
            .expect("tool started")
            .expect("tool_started_tx");
        let _ = next_matching(&mut rx, |e| {
            has_delta_op(e, &child_id, |op| {
                op["op"] == "entry_append" && op["entry"]["type"] == "tool_call"
            })
        })
        .await;
        let _ = tool_finish_tx.send(());

        let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-mc")).await;
        let _ = stop_watch_tx.send(());
        let events = collector.await.expect("collector");
        assert_eq!(
            events.len(),
            1,
            "expected exactly 1 completed callback after fail-open recovery: {events:?}"
        );
        assert_eq!(events[0].payload["status"], "completed");
        assert_eq!(
            events[0].payload["summary"],
            "Recovered after failed compact."
        );
        assert_eq!(factory.child_prompts.lock().await.len(), 2);
        engine.shutdown().await;
    }
}

/// Regression ④: `session.background_task.cancel` racing an immediate `-32800` compaction error
/// during `client.cancel().await` MUST settle the compaction milestone as `cancelled` (not
/// `failed`), suppress fail-open auto-continue, emit 1 `cancelled` callback, and leave parent
/// `backgroundTasks` empty without resurrecting the child.
#[tokio::test]
async fn mid_turn_auto_compaction_background_task_cancel_race_with_32800_settles_cancelled() {
    let (tool_started_tx, tool_started_rx) = oneshot::channel();
    let (tool_finish_tx, tool_finish_rx) = oneshot::channel();
    let (compact_started_tx, compact_started_rx) = oneshot::channel();

    let factory = Arc::new(MidTurnCompactChildFactory::new(
        CompactAction::CancelOnSignal {
            started_tx: compact_started_tx,
        },
        None,
        tool_started_tx,
        tool_finish_rx,
    ));
    let (engine, mut rx, child_id) =
        setup_mid_turn_compact_child_engine(Arc::clone(&factory)).await;
    let (stop_watch_tx, collector) = spawn_child_completed_collector(&engine);

    tokio::time::timeout(Duration::from_secs(5), tool_started_rx)
        .await
        .expect("tool started")
        .expect("tool_started_tx");
    let _ = next_matching(&mut rx, |e| {
        has_delta_op(e, &child_id, |op| {
            op["op"] == "entry_append" && op["entry"]["type"] == "tool_call"
        })
    })
    .await;
    let _ = tool_finish_tx.send(());

    tokio::time::timeout(Duration::from_secs(5), compact_started_rx)
        .await
        .expect("compact started")
        .expect("compact_started_tx");

    // Enqueue a follow-up prompt `Q2` while child is compacting to verify `background_task.cancel`
    // atomically pauses `queuedPrompts` without allowing `pop_next_after_compaction` to dispatch
    // `Q2`, resurrect parent `backgroundTasks`, or emit a 2nd `cancelled` callback.
    engine
        .handle_envelope(Envelope::new(
            "queue-q2-during-compact",
            "prompt.send",
            "2026-12-28T11:02:59Z",
            json!({ "sessionId": child_id, "prompt": "Queued follow-up Q2" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("queue-q2-during-compact")
    })
    .await;

    // Cancel the compacting child via parent `session.background_task.cancel`. Upstream
    // replies `-32800` immediately upon receiving `session/cancel`, racing `client.cancel().await`
    // before `compact_tx.send(UserCancelled)` executes.
    engine
        .handle_envelope(Envelope::new(
            "bg-cancel-compact",
            "session.background_task.cancel",
            "2026-12-28T11:03:00Z",
            json!({ "sessionId": "parent-mc", "taskId": child_id }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("bg-cancel-compact")
    })
    .await;
    let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-mc")).await;

    let _ = stop_watch_tx.send(());
    let events = collector.await.expect("collector");
    assert_eq!(
        events.len(),
        1,
        "expected exactly 1 cancelled callback on background_task.cancel: {events:?}"
    );
    assert_eq!(events[0].payload["status"], "cancelled");
    assert_eq!(
        factory.child_prompts.lock().await.len(),
        1,
        "must not resurrect fail-open auto-continue after background_task.cancel"
    );

    // Child compaction entry must be `cancelled` (not `failed` from `-32800`).
    engine
        .handle_envelope(Envelope::new(
            "sub-child-end",
            "session.subscribe",
            "2026-12-28T11:03:05Z",
            json!({ "sessionId": child_id }),
        ))
        .await;
    let child_snap = next_matching(&mut rx, |e| {
        e.message_type == "session.snapshot" && e.correlation_id.as_deref() == Some("sub-child-end")
    })
    .await;
    let compact_entries: Vec<&Value> = child_snap.payload["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["type"] == "compaction")
        .collect();
    assert_eq!(compact_entries.len(), 1);
    assert_eq!(
        compact_entries[0]["status"], "cancelled",
        "interrupted compaction must settle as cancelled, not failed: {compact_entries:?}"
    );
    assert_eq!(
        child_snap.payload["isQueuePaused"],
        json!(true),
        "queued follow-up prompt must be preserved paused after background_task.cancel"
    );
    assert_eq!(child_snap.payload["queuePauseReason"], json!("cancelled"));
    assert_eq!(
        arr_len(&child_snap.payload["queuedPrompts"]),
        1,
        "queued follow-up prompt Q2 must remain intact in queuedPrompts"
    );

    // Parent `backgroundTasks` must remain empty (never re-inserted by a resurrected continuation).
    engine
        .handle_envelope(Envelope::new(
            "sub-parent-end",
            "session.subscribe",
            "2026-12-28T11:03:06Z",
            json!({ "sessionId": "parent-mc" }),
        ))
        .await;
    let parent_snap = next_matching(&mut rx, |e| {
        e.message_type == "session.snapshot"
            && e.correlation_id.as_deref() == Some("sub-parent-end")
    })
    .await;
    assert_eq!(
        arr_len(&parent_snap.payload["backgroundTasks"]),
        0,
        "parent backgroundTasks must remain empty after background_task.cancel"
    );
    engine.shutdown().await;
}

/// Regression ⑤: `force_interrupt` Steer arriving during an active mid-turn auto-compaction
/// MUST settle the interrupted delegated turn as `cancelled` (no auto-continue resurrection),
/// then dispatch the steered prompt cleanly as a fresh turn.
#[tokio::test]
async fn mid_turn_auto_compaction_force_interrupt_steer_settles_cancelled_then_runs_steered_turn() {
    let (tool_started_tx, tool_started_rx) = oneshot::channel();
    let (tool_finish_tx, tool_finish_rx) = oneshot::channel();
    let (compact_started_tx, compact_started_rx) = oneshot::channel();
    let (compact_release_tx, compact_release_rx) = oneshot::channel();

    let factory = Arc::new(MidTurnCompactChildFactory::with_scripts(
        vec![CompactAction::CompleteIgnoringCancel {
            started_tx: compact_started_tx,
            release_rx: compact_release_rx,
            summary: "Compacted while force-steered.".into(),
        }],
        vec![ContinuationOutcome::Reply("Steered prompt reply.".into())],
        tool_started_tx,
        tool_finish_rx,
    ));
    let (engine, mut rx, child_id) =
        setup_mid_turn_compact_child_engine(Arc::clone(&factory)).await;
    let (stop_watch_tx, collector) = spawn_child_completed_collector(&engine);

    tokio::time::timeout(Duration::from_secs(5), tool_started_rx)
        .await
        .expect("tool started")
        .expect("tool_started_tx");
    let _ = next_matching(&mut rx, |e| {
        has_delta_op(e, &child_id, |op| {
            op["op"] == "entry_append" && op["entry"]["type"] == "tool_call"
        })
    })
    .await;
    let _ = tool_finish_tx.send(());

    tokio::time::timeout(Duration::from_secs(5), compact_started_rx)
        .await
        .expect("compact started")
        .expect("compact_started_tx");

    // Send a `force_interrupt` Steer onto the compacting child session.
    engine
        .handle_envelope(Envelope::new(
            "steer-compact",
            "prompt.send",
            "2026-12-28T11:04:00Z",
            json!({
                "sessionId": child_id,
                "prompt": "Switch to quick check",
                "dispatchMode": "steer",
                "forceInterrupt": true
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("steer-compact")
    })
    .await;

    // Release compaction RPC inside `cancel_grace`; steered prompt must run instead of auto-continue.
    let _ = compact_release_tx.send(());

    // Wait for BOTH: (1) parent wakeup from the cancelled delegated turn to finish, AND
    // (2) child's steered turn to finish with `completed`.
    let mut parent_idle = false;
    let mut child_steered_completed = false;
    while !(parent_idle && child_steered_completed) {
        let env = match tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("timed out waiting for force-steer settlement")
        {
            Ok(env) => env,
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => panic!("broadcast closed"),
        };
        if is_idle_delta(&env, "parent-mc") {
            parent_idle = true;
        }
        if env.message_type == "orchestration.child_completed"
            && env.payload["childSessionId"] == child_id
            && env.payload["status"] == "completed"
        {
            child_steered_completed = true;
        }
    }

    let _ = stop_watch_tx.send(());
    let events = collector.await.expect("collector");
    assert_eq!(
        events.len(),
        2,
        "expected [cancelled (interrupted turn), completed (steered turn)]: {events:?}"
    );
    assert_eq!(events[0].payload["status"], "cancelled");
    assert_eq!(events[0].payload["notifyParentOnComplete"], true);
    assert_eq!(events[1].payload["status"], "completed");
    assert_eq!(events[1].payload["notifyParentOnComplete"], false);
    assert_eq!(events[1].payload["summary"], "Steered prompt reply.");

    let prompts = factory.child_prompts.lock().await.clone();
    assert_eq!(
        prompts,
        vec![
            "Audit the whole codebase".to_string(),
            "Switch to quick check".to_string()
        ],
        "steered prompt must replace auto-continue (no silent continuation prompt)"
    );
    engine.shutdown().await;
}

/// Regression ⑥: Multi-pass consecutive mid-turn auto-compactions (`streak == 2`, 2 compactions
/// + 3 upstream prompts) MUST emit ZERO premature `cancelled` callbacks and EXACTLY 1 final
/// `completed` callback carrying the final pass summary.
#[tokio::test]
async fn mid_turn_auto_compaction_multi_pass_streak_preserves_callback_until_final_completion() {
    let (tool1_started_tx, tool1_started_rx) = oneshot::channel();
    let (tool1_finish_tx, tool1_finish_rx) = oneshot::channel();
    let (compact1_started_tx, compact1_started_rx) = oneshot::channel();
    let (compact1_release_tx, compact1_release_rx) = oneshot::channel();

    let (tool2_started_tx, tool2_started_rx) = oneshot::channel();
    let (tool2_finish_tx, tool2_finish_rx) = oneshot::channel();
    let (compact2_started_tx, compact2_started_rx) = oneshot::channel();
    let (compact2_release_tx, compact2_release_rx) = oneshot::channel();

    let factory = Arc::new(MidTurnCompactChildFactory::with_scripts(
        vec![
            CompactAction::CompleteOnRelease {
                started_tx: compact1_started_tx,
                release_rx: compact1_release_rx,
                summary: "Compacted pass 1.".into(),
            },
            CompactAction::CompleteOnRelease {
                started_tx: compact2_started_tx,
                release_rx: compact2_release_rx,
                summary: "Compacted pass 2.".into(),
            },
        ],
        vec![
            ContinuationOutcome::MidTurnCompactBoundary {
                tool_call_id: "tc-mc-2".into(),
                usage_used: 260_000,
                tool_started: tool2_started_tx,
                tool_finish: tool2_finish_rx,
            },
            ContinuationOutcome::Reply("Multi-pass final answer.".into()),
        ],
        tool1_started_tx,
        tool1_finish_rx,
    ));

    let (engine, mut rx, child_id) =
        setup_mid_turn_compact_child_engine(Arc::clone(&factory)).await;
    let (stop_watch_tx, collector) = spawn_child_completed_collector(&engine);

    // Pass 1: hit 250k -> tool boundary -> compaction #1.
    tokio::time::timeout(Duration::from_secs(5), tool1_started_rx)
        .await
        .expect("tool1 started")
        .expect("tool1_started_tx");
    let _ = next_matching(&mut rx, |e| {
        has_delta_op(e, &child_id, |op| {
            op["op"] == "entry_append" && op["entry"]["type"] == "tool_call"
        })
    })
    .await;
    let _ = tool1_finish_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), compact1_started_rx)
        .await
        .expect("compact1 started")
        .expect("compact1_started_tx");
    let _ = compact1_release_tx.send(());

    // Pass 2: continuation #1 hits 260k -> tool boundary -> compaction #2.
    tokio::time::timeout(Duration::from_secs(5), tool2_started_rx)
        .await
        .expect("tool2 started")
        .expect("tool2_started_tx");
    let _ = next_matching(&mut rx, |e| {
        has_delta_op(e, &child_id, |op| {
            op["op"] == "entry_append"
                && op["entry"]["type"] == "tool_call"
                && op["entry"]["toolCallId"] == "tc-mc-2"
        })
    })
    .await;
    let _ = tool2_finish_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), compact2_started_rx)
        .await
        .expect("compact2 started")
        .expect("compact2_started_tx");

    // Parent must STILL track child as running during the second compaction pass.
    engine
        .handle_envelope(Envelope::new(
            "sub-parent-mid2",
            "session.subscribe",
            "2026-12-28T11:05:00Z",
            json!({ "sessionId": "parent-mc" }),
        ))
        .await;
    let mid_snap = next_matching(&mut rx, |e| {
        e.message_type == "session.snapshot"
            && e.correlation_id.as_deref() == Some("sub-parent-mid2")
    })
    .await;
    assert_eq!(arr_len(&mid_snap.payload["backgroundTasks"]), 1);

    // Release compaction #2 -> continuation #2 finishes -> parent wakes once.
    let _ = compact2_release_tx.send(());
    let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-mc")).await;

    let _ = stop_watch_tx.send(());
    let events = collector.await.expect("collector");
    assert_eq!(
        events.len(),
        1,
        "expected exactly 1 final completed callback across 2 consecutive compactions: {events:?}"
    );
    assert_eq!(events[0].payload["status"], "completed");
    assert_eq!(events[0].payload["notifyParentOnComplete"], true);
    assert_eq!(events[0].payload["summary"], "Multi-pass final answer.");
    assert_eq!(factory.compact_calls.load(Ordering::SeqCst), 2);
    assert_eq!(factory.child_prompts.lock().await.len(), 3);
    assert_eq!(factory.parent_prompts.lock().await.len(), 1);
    engine.shutdown().await;
}

/// Regression ⑦: `session.disconnect(evict: false)` during mid-turn auto-compaction with a
/// queued follow-up prompt `Q2` MUST emit exactly 1 `cancelled` callback, pause `Q2` without
/// dispatching/respawning the disconnected child, and leave parent `backgroundTasks` empty.
#[tokio::test]
async fn mid_turn_auto_compaction_disconnect_without_evict_pauses_queue_and_never_respawns() {
    let (tool_started_tx, tool_started_rx) = oneshot::channel();
    let (tool_finish_tx, tool_finish_rx) = oneshot::channel();
    let (compact_started_tx, compact_started_rx) = oneshot::channel();
    let (_compact_release_tx, compact_release_rx) = oneshot::channel();

    let factory = Arc::new(MidTurnCompactChildFactory::new(
        CompactAction::CompleteOnRelease {
            started_tx: compact_started_tx,
            release_rx: compact_release_rx,
            summary: "Unreachable after disconnect.".into(),
        },
        None,
        tool_started_tx,
        tool_finish_rx,
    ));
    let (engine, mut rx, child_id) =
        setup_mid_turn_compact_child_engine(Arc::clone(&factory)).await;
    let (stop_watch_tx, collector) = spawn_child_completed_collector(&engine);

    tokio::time::timeout(Duration::from_secs(5), tool_started_rx)
        .await
        .expect("tool started")
        .expect("tool_started_tx");
    let _ = next_matching(&mut rx, |e| {
        has_delta_op(e, &child_id, |op| {
            op["op"] == "entry_append" && op["entry"]["type"] == "tool_call"
        })
    })
    .await;
    let _ = tool_finish_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), compact_started_rx)
        .await
        .expect("compact started")
        .expect("compact_started_tx");

    // Queue follow-up prompt `Q2` while child is compacting.
    engine
        .handle_envelope(Envelope::new(
            "queue-q2-disc",
            "prompt.send",
            "2026-12-28T11:06:00Z",
            json!({ "sessionId": child_id, "prompt": "Queued Q2 across disconnect" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("queue-q2-disc")
    })
    .await;

    // Issue `session.disconnect { evict: false }`.
    engine
        .handle_envelope(Envelope::new(
            "disc-child",
            "session.disconnect",
            "2026-12-28T11:06:01Z",
            json!({ "sessionId": child_id, "evict": false }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("disc-child")
    })
    .await;
    let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-mc")).await;

    // Yield briefly so any bogus post-disconnect `pop_next_after_compaction` respawn would surface.
    tokio::task::yield_now().await;

    let _ = stop_watch_tx.send(());
    let events = collector.await.expect("collector");
    assert_eq!(
        events.len(),
        1,
        "expected exactly 1 cancelled callback on session.disconnect: {events:?}"
    );
    assert_eq!(events[0].payload["status"], "cancelled");
    assert_eq!(events[0].payload["summary"], "Session disconnected.");
    assert_eq!(
        factory.child_prompts.lock().await.len(),
        1,
        "disconnected child must never dispatch queued Q2 or auto-continue"
    );

    engine
        .handle_envelope(Envelope::new(
            "sub-child-disc",
            "session.subscribe",
            "2026-12-28T11:06:05Z",
            json!({ "sessionId": child_id }),
        ))
        .await;
    let child_snap = next_matching(&mut rx, |e| {
        e.message_type == "session.snapshot"
            && e.correlation_id.as_deref() == Some("sub-child-disc")
    })
    .await;
    assert_eq!(child_snap.payload["header"]["isConnected"], json!(false));
    assert_eq!(child_snap.payload["isQueuePaused"], json!(true));
    assert_eq!(child_snap.payload["queuePauseReason"], json!("cancelled"));
    assert_eq!(arr_len(&child_snap.payload["queuedPrompts"]), 1);

    engine
        .handle_envelope(Envelope::new(
            "sub-parent-disc",
            "session.subscribe",
            "2026-12-28T11:06:06Z",
            json!({ "sessionId": "parent-mc" }),
        ))
        .await;
    let parent_snap = next_matching(&mut rx, |e| {
        e.message_type == "session.snapshot"
            && e.correlation_id.as_deref() == Some("sub-parent-disc")
    })
    .await;
    assert_eq!(arr_len(&parent_snap.payload["backgroundTasks"]), 0);
    engine.shutdown().await;
}

/// Regression ⑧: `force_interrupt` Steer during mid-turn auto-compaction when upstream closes
/// the stdio stream on `session/cancel` MUST settle the interrupted delegated turn as `cancelled`
/// (never mis-settling as `Error`/`failed` or wiping `steer_buffer`), detach the dead transport,
/// and cold-reconnect to execute the steered turn cleanly.
#[tokio::test]
async fn mid_turn_auto_compaction_force_steer_upstream_eof_on_cancel_runs_steered_turn() {
    let (tool_started_tx, tool_started_rx) = oneshot::channel();
    let (tool_finish_tx, tool_finish_rx) = oneshot::channel();
    let (compact_started_tx, compact_started_rx) = oneshot::channel();

    let factory = Arc::new(MidTurnCompactChildFactory::with_scripts(
        vec![CompactAction::DropTransportOnCancel {
            started_tx: compact_started_tx,
        }],
        vec![ContinuationOutcome::Reply(
            "Cold-resumed steered reply.".into(),
        )],
        tool_started_tx,
        tool_finish_rx,
    ));
    let (engine, mut rx, child_id) =
        setup_mid_turn_compact_child_engine(Arc::clone(&factory)).await;
    let (stop_watch_tx, collector) = spawn_child_completed_collector(&engine);

    tokio::time::timeout(Duration::from_secs(5), tool_started_rx)
        .await
        .expect("tool started")
        .expect("tool_started_tx");
    let _ = next_matching(&mut rx, |e| {
        has_delta_op(e, &child_id, |op| {
            op["op"] == "entry_append" && op["entry"]["type"] == "tool_call"
        })
    })
    .await;
    let _ = tool_finish_tx.send(());

    tokio::time::timeout(Duration::from_secs(5), compact_started_rx)
        .await
        .expect("compact started")
        .expect("compact_started_tx");

    engine
        .handle_envelope(Envelope::new(
            "steer-eof-compact",
            "prompt.send",
            "2026-12-28T11:07:00Z",
            json!({
                "sessionId": child_id,
                "prompt": "Run steered check after EOF",
                "dispatchMode": "steer",
                "forceInterrupt": true
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("steer-eof-compact")
    })
    .await;

    let mut parent_idle = false;
    let mut child_steered_completed = false;
    while !(parent_idle && child_steered_completed) {
        let env = match tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("timed out waiting for force-steer EOF-on-cancel settlement")
        {
            Ok(env) => env,
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => panic!("broadcast closed"),
        };
        if is_idle_delta(&env, "parent-mc") {
            parent_idle = true;
        }
        if env.message_type == "orchestration.child_completed"
            && env.payload["childSessionId"] == child_id
            && env.payload["status"] == "completed"
        {
            child_steered_completed = true;
        }
    }

    let _ = stop_watch_tx.send(());
    let events = collector.await.expect("collector");
    assert_eq!(
        events.len(),
        2,
        "expected [cancelled (interrupted turn), completed (cold-resumed steered turn)]: {events:?}"
    );
    assert_eq!(events[0].payload["status"], "cancelled");
    assert_eq!(events[0].payload["notifyParentOnComplete"], true);
    assert_eq!(events[1].payload["status"], "completed");
    assert_eq!(events[1].payload["notifyParentOnComplete"], false);
    assert_eq!(events[1].payload["summary"], "Cold-resumed steered reply.");

    let prompts = factory.child_prompts.lock().await.clone();
    assert_eq!(
        prompts.len(),
        2,
        "child must cold-reconnect and execute the steered prompt: {prompts:?}"
    );
    assert_eq!(prompts[0], "Audit the whole codebase");
    assert!(
        prompts[1].contains("Run steered check after EOF"),
        "cold-resumed steered prompt must reach upstream: {}",
        prompts[1]
    );
    engine.shutdown().await;
}

/// Regression ⑨: Empty-text `force_interrupt` Steer (`prompt: ""`, `dispatchMode: "steer"`,
/// `forceInterrupt: true`) during in-flight mid-turn auto-compaction MUST escalate to
/// `"steer_cancelling"` (never `"ignored_empty"`), interrupt compaction, suppress auto-continue
/// even with an empty `steer_buffer`, emit exactly 1 `cancelled` callback to the parent, and
/// leave parent `backgroundTasks` empty.
#[tokio::test]
async fn mid_turn_auto_compaction_empty_force_interrupt_escalation_interrupts_and_settles_cancelled(
) {
    let (tool_started_tx, tool_started_rx) = oneshot::channel();
    let (tool_finish_tx, tool_finish_rx) = oneshot::channel();
    let (compact_started_tx, compact_started_rx) = oneshot::channel();

    let factory = Arc::new(MidTurnCompactChildFactory::with_scripts(
        vec![CompactAction::CancelOnSignal {
            started_tx: compact_started_tx,
        }],
        vec![ContinuationOutcome::Reply(
            "Must never run after empty forceInterrupt.".into(),
        )],
        tool_started_tx,
        tool_finish_rx,
    ));
    let (engine, mut rx, child_id) =
        setup_mid_turn_compact_child_engine(Arc::clone(&factory)).await;
    let (stop_watch_tx, collector) = spawn_child_completed_collector(&engine);

    tokio::time::timeout(Duration::from_secs(5), tool_started_rx)
        .await
        .expect("tool started")
        .expect("tool_started_tx");
    let _ = next_matching(&mut rx, |e| {
        has_delta_op(e, &child_id, |op| {
            op["op"] == "entry_append" && op["entry"]["type"] == "tool_call"
        })
    })
    .await;
    let _ = tool_finish_tx.send(());

    tokio::time::timeout(Duration::from_secs(5), compact_started_rx)
        .await
        .expect("compact started")
        .expect("compact_started_tx");

    // Enqueue a follow-up prompt `Q2` while compacting; empty `forceInterrupt` MUST pause `Q2`
    // (`queuePauseReason: "cancelled"`) and reset `steerPhase` to `"idle"` instead of
    // auto-dispatching `Q2` or stranding it unpaused.
    engine
        .handle_envelope(Envelope::new(
            "queue-q2-empty-force",
            "prompt.send",
            "2026-12-28T11:07:59Z",
            json!({ "sessionId": child_id, "prompt": "Queued Q2 must pause on empty forceInterrupt" }),
        ))
        .await;
    let _ = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("queue-q2-empty-force")
    })
    .await;

    // Empty-text force_interrupt escalation (matching the mobile "Force interrupt" button).
    engine
        .handle_envelope(Envelope::new(
            "empty-force-steer",
            "prompt.send",
            "2026-12-28T11:08:00Z",
            json!({
                "sessionId": child_id,
                "prompt": "",
                "dispatchMode": "steer",
                "forceInterrupt": true
            }),
        ))
        .await;
    let ack = next_matching(&mut rx, |e| {
        e.message_type == "ack" && e.correlation_id.as_deref() == Some("empty-force-steer")
    })
    .await;
    assert_eq!(
        ack.payload["detail"], "steer_cancelling",
        "empty force_interrupt during compaction must escalate instead of ignored_empty: {ack:?}"
    );

    let _ = next_matching(&mut rx, |e| is_idle_delta(e, "parent-mc")).await;
    tokio::task::yield_now().await;
    let _ = stop_watch_tx.send(());
    let events = collector.await.expect("collector");
    assert_eq!(
        events.len(),
        1,
        "expected exactly 1 cancelled callback on empty force_interrupt: {events:?}"
    );
    assert_eq!(events[0].payload["status"], "cancelled");
    assert_eq!(events[0].payload["notifyParentOnComplete"], true);

    assert_eq!(
        factory.child_prompts.lock().await.len(),
        1,
        "empty force_interrupt must suppress auto-continue and never auto-dispatch Q2"
    );

    engine
        .handle_envelope(Envelope::new(
            "sub-child-empty-force",
            "session.subscribe",
            "2026-12-28T11:08:04Z",
            json!({ "sessionId": child_id }),
        ))
        .await;
    let child_snap = next_matching(&mut rx, |e| {
        e.message_type == "session.snapshot"
            && e.correlation_id.as_deref() == Some("sub-child-empty-force")
    })
    .await;
    assert!(
        child_snap.payload["steerPhase"].is_null(),
        "steerPhase must reset to Idle (omitted on wire): {}",
        child_snap.payload
    );
    assert_eq!(child_snap.payload["isQueuePaused"], json!(true));
    assert_eq!(child_snap.payload["queuePauseReason"], json!("cancelled"));
    assert_eq!(arr_len(&child_snap.payload["queuedPrompts"]), 1);

    engine
        .handle_envelope(Envelope::new(
            "sub-parent-empty-force",
            "session.subscribe",
            "2026-12-28T11:08:05Z",
            json!({ "sessionId": "parent-mc" }),
        ))
        .await;
    let parent_snap = next_matching(&mut rx, |e| {
        e.message_type == "session.snapshot"
            && e.correlation_id.as_deref() == Some("sub-parent-empty-force")
    })
    .await;
    assert_eq!(arr_len(&parent_snap.payload["backgroundTasks"]), 0);
    engine.shutdown().await;
}

/// Regression: When a parent creates a child with `notifyParentOnComplete: true` (via explicit
/// `session.create` + delegated first turn or implicit `orchestration.send_to_session`),
/// subsequent human-initiated turns (`prompt.send` with no `sourceSessionId` and no explicit
/// `notifyParentOnComplete`) MUST still emit `orchestration.child_completed` for UI updates,
/// MUST set `notifyParentOnComplete: false`, and MUST NOT wake the parent LLM; later delegated
/// turns carrying `sourceSessionId` continue to wake the parent as configured.
#[tokio::test]
async fn non_delegated_human_followup_emits_child_completed_without_waking_parent() {
    let mut cx = Cx::new(None).await;
    // ACP allocation order:
    // - acp-1: child-sticky (4 turns: delegated #1, human #2, delegated prompt.send #3, send_to_session #4)
    // - acp-2: parent-sticky (3 wakeups: after child turn #1, #3, #4 — NEVER after human turn #2)
    // - acp-3: implicit child via send_to_session (2 turns: delegated #1, human #2)
    let f = &cx.factory;
    f.push_imm("acp-1", "Initial delegated answer.").await;
    f.push_imm("acp-1", "Human follow-up answer.").await;
    f.push_imm("acp-1", "Delegated default-wakeup answer.")
        .await;
    f.push_imm("acp-1", "Delegated explicit-wakeup answer.")
        .await;
    f.push_imm("acp-2", "Parent ack 1.").await;
    f.push_imm("acp-2", "Parent ack 3.").await;
    f.push_imm("acp-2", "Parent ack 4.").await;
    f.push_imm("acp-2", "Parent ack implicit 1.").await;
    f.push_imm("acp-3", "Implicit child delegated answer.")
        .await;
    f.push_imm("acp-3", "Implicit child human answer.").await;

    cx.hydrate("parent-sticky", "Sticky Guard Parent").await;
    let _ = cx.wait_ack("hyd-parent-sticky").await;

    // 1. Create child with session-level `notifyParentOnComplete: true`, then send initial
    //    delegated prompt with `sourceSessionId` (omitting per-turn `notifyParentOnComplete`
    //    so it exercises session-default inheritance).
    cx.send(
        "mk-child-sticky",
        "session.create",
        json!({
            "sessionId": "child-sticky",
            "title": "Sticky Guard Child",
            "workspacePath": "/repo",
            "agentId": "agy",
            "parentSessionId": "parent-sticky",
            "parentNodeId": "node-desktop-1",
            "notifyParentOnComplete": true
        }),
    )
    .await;
    let _ = cx.wait_ack("mk-child-sticky").await;

    let (stop_tx, collector) = spawn_child_completed_collector(&cx.engine);

    cx.send(
        "p-delegated-1",
        "prompt.send",
        json!({
            "sessionId": "child-sticky",
            "prompt": "Initial delegated task",
            "sourceSessionId": "parent-sticky",
            "sourceNodeId": "node-desktop-1"
        }),
    )
    .await;
    let _ = cx.wait_ack("p-delegated-1").await;
    let ev1 = cx.wait_child_completed("child-sticky").await;
    assert_eq!(ev1.payload["status"], "completed");
    assert_eq!(ev1.payload["notifyParentOnComplete"], true);
    assert_eq!(ev1.payload["summary"], "Initial delegated answer.");
    cx.wait_idle("parent-sticky").await;
    assert_eq!(cx.factory.prompts_for("acp-2").await.len(), 1);
    let parent_updated_after_turn1 = cx
        .snapshot("sub-parent-after-1", "parent-sticky")
        .await
        .payload["header"]["updatedAt"]
        .as_str()
        .map(str::to_string);

    // 2. Human enters child UI directly and sends a non-delegated `prompt.send` (no
    //    `sourceSessionId`, no `notifyParentOnComplete`): MUST still emit
    //    `orchestration.child_completed`, MUST carry `notifyParentOnComplete: false`, and
    //    MUST NOT wake `parent-sticky`.
    cx.prompt("p-human-2", "child-sticky", "Human direct question")
        .await;
    let _ = cx.wait_ack("p-human-2").await;
    let ev2 = cx.wait_child_completed("child-sticky").await;
    assert_eq!(ev2.payload["parentSessionId"], "parent-sticky");
    assert_eq!(ev2.payload["status"], "completed");
    assert_eq!(
        ev2.payload["notifyParentOnComplete"], false,
        "non-delegated human turn must not wake parent even when session notifyParentOnComplete=true"
    );
    assert_eq!(ev2.payload["summary"], "Human follow-up answer.");
    cx.wait_bg_empty("parent-sticky").await;

    let parent_snap_after_human = cx.snapshot("sub-parent-after-2", "parent-sticky").await;
    assert_eq!(parent_snap_after_human.payload["header"]["status"], "idle");
    assert_eq!(
        parent_snap_after_human.payload["header"]["updatedAt"].as_str(),
        parent_updated_after_turn1.as_deref(),
        "non-delegated child completion must not wake parent or advance parent updatedAt"
    );
    assert_eq!(
        cx.factory.prompts_for("acp-2").await.len(),
        1,
        "parent LLM must not receive a wakeup turn from human chat in child"
    );
    assert_eq!(
        parent_snap_after_human.payload["entries"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["type"] == "child_completion")
            .count(),
        1
    );

    // 3. Parent delegates again via `prompt.send` with `sourceSessionId` (inheriting session
    //    default `true`) -> MUST wake parent again.
    cx.send(
        "p-delegated-3",
        "prompt.send",
        json!({
            "sessionId": "child-sticky",
            "prompt": "Second delegated task via prompt.send",
            "sourceSessionId": "parent-sticky",
            "sourceNodeId": "node-desktop-1"
        }),
    )
    .await;
    let _ = cx.wait_ack("p-delegated-3").await;
    let ev3 = cx.wait_child_completed("child-sticky").await;
    assert_eq!(ev3.payload["status"], "completed");
    assert_eq!(ev3.payload["notifyParentOnComplete"], true);
    assert_eq!(ev3.payload["summary"], "Delegated default-wakeup answer.");
    cx.wait_idle("parent-sticky").await;
    assert_eq!(cx.factory.prompts_for("acp-2").await.len(), 2);

    // 4. Parent delegates via `orchestration.send_to_session` with explicit `notifyParentOnComplete: true`.
    cx.send(
        "p-delegated-4",
        "orchestration.send_to_session",
        json!({
            "callerNodeId": "node-desktop-1",
            "callerSessionId": "parent-sticky",
            "sessionId": "child-sticky",
            "prompt": "Third delegated task via send_to_session",
            "notifyParentOnComplete": true
        }),
    )
    .await;
    let _ = cx.wait_ack("p-delegated-4").await;
    let ev4 = cx.wait_child_completed("child-sticky").await;
    assert_eq!(ev4.payload["status"], "completed");
    assert_eq!(ev4.payload["notifyParentOnComplete"], true);
    assert_eq!(ev4.payload["summary"], "Delegated explicit-wakeup answer.");
    cx.wait_idle("parent-sticky").await;
    assert_eq!(cx.factory.prompts_for("acp-2").await.len(), 3);

    // 5. Implicit child created via `orchestration.send_to_session(..., notifyParentOnComplete: true)`
    //    wakes parent on Turn 1, then does NOT wake parent on a subsequent direct human prompt.
    let implicit_child = cx
        .dispatch_child(
            "disp-implicit-sticky",
            "parent-sticky",
            "Implicit delegated work",
            Some(true),
        )
        .await;
    let ev_imp_1 = cx.wait_child_completed(&implicit_child).await;
    assert_eq!(ev_imp_1.payload["notifyParentOnComplete"], true);
    cx.wait_idle("parent-sticky").await;
    assert_eq!(cx.factory.prompts_for("acp-2").await.len(), 4);

    cx.prompt(
        "p-imp-human",
        &implicit_child,
        "Human chat on implicit child",
    )
    .await;
    let _ = cx.wait_ack("p-imp-human").await;
    let ev_imp_2 = cx.wait_child_completed(&implicit_child).await;
    assert_eq!(ev_imp_2.payload["status"], "completed");
    assert_eq!(ev_imp_2.payload["notifyParentOnComplete"], false);
    cx.wait_bg_empty("parent-sticky").await;
    assert_eq!(cx.factory.prompts_for("acp-2").await.len(), 4);

    let _ = stop_tx.send(());
    let collected = collector.await.expect("collector");
    assert_eq!(collected.len(), 6);
    cx.shutdown().await;
}
