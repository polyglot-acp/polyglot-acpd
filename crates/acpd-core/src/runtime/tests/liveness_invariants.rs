//! Generic Chaos & Liveness Invariant Test Suite.
//!
//! Verifies state-machine liveness across all session-exclusive / long-running operations
//! (`session.compact` native RPC, `session.compact` `/compact` fallback, `prompt.send`,
//! cold `ensure_connected`, `force_interrupt` steer, `session.disconnect`, and cold
//! `session.hydrate`) under fault injection:
//!
//! 1. Upstream permanent hang / half-open network timeout
//! 2. User `prompt.cancel` while upstream ignores cooperative `session/cancel`
//! 3. Abrupt upstream `PeerEvent::Closed` / EOF mid-operation
//! 4. `force_interrupt` steer & `session.disconnect` mid-hang
//!
//! Every fault matrix cell MUST pass the shared `assert_session_recovers_and_accepts_followup`
//! contract:
//! - Bounded recovery (`< 1s` with injected short timeout budgets)
//! - Zero lingering `in_progress` / `pending` / streaming entries and zero stuck locks
//! - Immediate follow-up mutating control commands (`session.config.set`, `session.update`)
//!   succeed without returning `session_busy` / `already_compacting`
//! - Immediate follow-up `prompt.send` is `accepted` (not wedged in `queued_prompts`) and
//!   completes end-to-end on a fresh healthy connection
//! - Immediate follow-up `session.compact` succeeds cleanly.

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{broadcast, Notify};

use super::*;
use crate::acp::{CompactionStatus, JsonRpcFrame, ToolCallStatus};
use crate::config::{RuntimeConfig, TimeoutBudget};
use crate::hub::*;
use crate::provider::load_provider_manifest_str;

#[derive(Debug, Clone)]
enum ChaosBehavior {
    /// Normal healthy upstream ACP peer supporting initialize, new, config, compact RPC, and prompts.
    Healthy { advertise_compact_rpc: bool },
    /// Hangs forever on `_polyglot/compact` RPC; if `ignore_cancel` is true, also ignores `session/cancel`.
    HangOnCompactRpc { ignore_cancel: bool },
    /// Does not advertise compact RPC; hangs forever on `/compact` slash prompt.
    HangOnSlashCompact { ignore_cancel: bool },
    /// Emits open tool call + streaming text then hangs forever on normal `session/prompt`.
    HangOnPromptTurn { ignore_cancel: bool },
    /// Completes `initialize`, then hangs forever on `session/new`.
    HangOnSessionSetup,
    /// Abruptly closes transport (EOF -> `PeerEvent::Closed`) immediately after receiving `_polyglot/compact`.
    DropPeerMidCompactRpc,
    /// Abruptly closes transport (EOF -> `PeerEvent::Closed`) immediately after receiving `/compact` prompt.
    DropPeerMidSlashCompact,
    /// Emits open tool call + streaming text on `session/prompt`, then abruptly closes transport.
    DropPeerMidPromptTurn,
    /// Starts an `IsDaemon: true` background command, yields cleanly to `Idle`, then triggers a
    /// proactive Reactive Wakeup (NO new `user_prompt`) with a `tool_call` that transitions to
    /// `failed` while `session/prompt` hangs forever.
    ReactiveDaemonWakeupWithFailedToolHang { ignore_cancel: bool },
    /// Abruptly closes transport (EOF -> `PeerEvent::Closed`) during `session/new` before `sess.live`
    /// is installed.
    DropPeerDuringSetup,
    /// Advertises `loadSession: true` and hangs forever on `session/load` while `replaying_load` is true.
    HangOnSessionLoad,
    /// Emits streaming text (no foreground tool calls) and hangs forever on `session/prompt`,
    /// exercising `ScheduledCancelNow` when `session.compact` is requested mid-turn.
    HangOnPromptTurnNoTools { ignore_cancel: bool },
    /// Hangs forever on `session/set_config_option` during cold-connect preference hydration.
    HangOnInitialConfigOption,
    /// Hangs on `_polyglot/compact` ignoring cancel, then waits briefly after client closes stdin
    /// before dropping `server_write` so a delayed stale `PeerEvent::Closed` arrives AFTER Peer #2
    /// has already been established.
    HangOnCompactWithDelayedStaleEof,
    /// Does not advertise native compact RPC; on `/compact` slash prompt, emits an upstream
    /// `session/request_permission` request (putting session into `NeedsPermission`) and hangs.
    SlashCompactRequestsPermissionThenHangs,
    /// Starts an `IsDaemon: true` background command and yields cleanly to `Idle` while holding
    /// the original `session/prompt` RPC open. When `_polyglot/compact` arrives, immediately
    /// resolves the stale detached `session/prompt` with `end_turn` while delaying the compact
    /// response so any unguarded detached waiter would clobber compaction and drop queued prompts.
    DaemonYieldThenResolveDuringCompact,
    /// Connects normally, then hangs forever when `session/set_config_option` receives value `"m2"`
    /// (exercising `prompt.cancel` interruption during `run_prompt_turn` Step 2.5 config overrides).
    HangOnPerTurnConfigOverride,
    /// Emits `session/request_permission` (putting session into `NeedsPermission` with
    /// `has_pending_permission == true`), pauses briefly, then abruptly drops the peer transport.
    RequestPermissionThenDropPeer,
    /// Connects normally, then pauses briefly on `session/set_config_option` (`"m2"`) after
    /// signaling `op_started` before returning success, allowing tests to drop `active_turn_cancel`
    /// mid-Step 2.5 and verify Step 3 does not re-poll a completed `oneshot::Receiver`.
    SlowPerTurnConfigOverrideThenSucceed,
    /// Pauses briefly during `session/new` after signaling `op_started` before succeeding,
    /// allowing tests to drop `active_turn_cancel` mid-Step 2 with empty `config_overrides` and
    /// verify Step 2 & Step 3 complete cleanly without cancelling or re-polling `oneshot::Receiver`.
    SlowSessionNewThenSucceed,
    /// Starts an `IsDaemon: true` background command and yields to `Idle`, then emits an
    /// unresolved `session/request_permission` (signaling `op_started`) and waits on `release`
    /// before resolving the detached `session/prompt` with `end_turn`.
    DaemonYieldThenPermissionAndResolve { release: Arc<Notify> },
    /// Starts an `IsDaemon: true` background command and yields cleanly to `Idle`, then hangs
    /// forever (ignoring cancel) on the subsequent `session/prompt` on the same hot peer so
    /// `prompt_turn` timeout / forced-cancel teardown exercises `forced_disconnect` with a live
    /// background daemon.
    DaemonYieldThenHangNextTurn,
    /// On `_polyglot/compact`, immediately emits a terminal `compaction_update` (`Completed`,
    /// which flips `state.usage.compaction_in_progress = false`), signals `op_started`, and then
    /// hangs forever ignoring `session/cancel`.
    CompactEmitsTerminalUpdateThenHangs,
}

struct ChaosTransportFactory {
    queue: Arc<Mutex<VecDeque<ChaosBehavior>>>,
    op_started: Arc<Notify>,
    healthy_advertise_rpc: bool,
}

impl ChaosTransportFactory {
    fn new(behaviors: Vec<ChaosBehavior>, healthy_advertise_rpc: bool) -> (Self, Arc<Notify>) {
        let op_started = Arc::new(Notify::new());
        (
            Self {
                queue: Arc::new(Mutex::new(behaviors.into())),
                op_started: op_started.clone(),
                healthy_advertise_rpc,
            },
            op_started,
        )
    }
}

impl AgentTransportFactory for ChaosTransportFactory {
    fn connect<'a>(
        &'a self,
        _manifest: &'a ProviderManifest,
        _working_dir: &'a str,
        _env_overrides: &'a BTreeMap<String, String>,
    ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
        let behavior = self
            .queue
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(ChaosBehavior::Healthy {
                advertise_compact_rpc: self.healthy_advertise_rpc,
            });
        let op_started = self.op_started.clone();

        Box::pin(async move {
            let (client_read, mut server_write) = tokio::io::duplex(32768);
            let (server_read, client_write) = tokio::io::duplex(32768);

            tokio::spawn(async move {
                let mut reader = BufReader::new(server_read);
                let mut line = String::new();
                let mut pending_cancel_id = None;
                let mut reactive_wakeup_triggered = false;
                let mut initial_config_hung = false;
                let mut detached_prompt_id = None;

                while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                    let frame: JsonRpcFrame = match serde_json::from_str(line.trim()) {
                        Ok(f) => f,
                        Err(_) => {
                            line.clear();
                            continue;
                        }
                    };
                    line.clear();

                    let method = frame.method.as_deref().unwrap_or("");
                    match method {
                        "initialize" => {
                            let advertise_rpc = matches!(
                                behavior,
                                ChaosBehavior::Healthy {
                                    advertise_compact_rpc: true
                                } | ChaosBehavior::HangOnCompactRpc { .. }
                                    | ChaosBehavior::DropPeerMidCompactRpc
                                    | ChaosBehavior::HangOnCompactWithDelayedStaleEof
                                    | ChaosBehavior::DaemonYieldThenResolveDuringCompact
                                    | ChaosBehavior::CompactEmitsTerminalUpdateThenHangs
                            );
                            let supports_load =
                                matches!(behavior, ChaosBehavior::HangOnSessionLoad);
                            let mut caps = json!({
                                "loadSession": supports_load,
                                "sessionCapabilities": {}
                            });
                            if advertise_rpc {
                                caps["sessionCapabilities"]["compact"] =
                                    json!({ "method": "_polyglot/compact" });
                            }
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": frame.id,
                                "result": {
                                    "protocolVersion": 1,
                                    "agentCapabilities": caps
                                }
                            });
                            if server_write
                                .write_all(format!("{resp}\n").as_bytes())
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        "session/load" => {
                            if matches!(behavior, ChaosBehavior::HangOnSessionLoad) {
                                op_started.notify_waiters();
                                std::future::pending::<()>().await;
                            }
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": frame.id,
                                "result": { "sessionId": "acp-chaos-sid" }
                            });
                            let _ = server_write.write_all(format!("{resp}\n").as_bytes()).await;
                        }
                        "session/new" => {
                            if matches!(behavior, ChaosBehavior::HangOnSessionSetup) {
                                op_started.notify_waiters();
                                std::future::pending::<()>().await;
                            }
                            if matches!(behavior, ChaosBehavior::SlowSessionNewThenSucceed) {
                                op_started.notify_waiters();
                                tokio::time::sleep(Duration::from_millis(80)).await;
                            }
                            if matches!(behavior, ChaosBehavior::DropPeerDuringSetup) {
                                op_started.notify_waiters();
                                drop(server_write);
                                return;
                            }
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": frame.id,
                                "result": {
                                    "sessionId": "acp-chaos-sid",
                                    "configOptions": [{
                                        "id": "model",
                                        "name": "Model",
                                        "category": "model",
                                        "currentValue": "m1",
                                        "options": [
                                            { "value": "m1", "name": "Model 1" },
                                            { "value": "m2", "name": "Model 2" }
                                        ]
                                    }]
                                }
                            });
                            if server_write
                                .write_all(format!("{resp}\n").as_bytes())
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        "session/set_config_option" => {
                            let val = frame
                                .params
                                .as_ref()
                                .and_then(|p| p.get("value"))
                                .and_then(|v| v.as_str())
                                .unwrap_or("m1");
                            if matches!(behavior, ChaosBehavior::HangOnInitialConfigOption)
                                && !initial_config_hung
                            {
                                initial_config_hung = true;
                                op_started.notify_waiters();
                                continue;
                            }
                            if matches!(behavior, ChaosBehavior::HangOnPerTurnConfigOverride)
                                && val == "m2"
                            {
                                op_started.notify_waiters();
                                continue;
                            }
                            if matches!(
                                behavior,
                                ChaosBehavior::SlowPerTurnConfigOverrideThenSucceed
                            ) && val == "m2"
                            {
                                op_started.notify_waiters();
                                tokio::time::sleep(Duration::from_millis(80)).await;
                            }
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": frame.id,
                                "result": {
                                    "configOptions": [{
                                        "id": "model",
                                        "name": "Model",
                                        "category": "model",
                                        "currentValue": val,
                                        "options": [
                                            { "value": "m1", "name": "Model 1" },
                                            { "value": "m2", "name": "Model 2" }
                                        ]
                                    }]
                                }
                            });
                            let _ = server_write.write_all(format!("{resp}\n").as_bytes()).await;
                        }
                        "_polyglot/compact" => match behavior {
                            ChaosBehavior::HangOnCompactRpc { ignore_cancel } => {
                                op_started.notify_waiters();
                                if !ignore_cancel {
                                    pending_cancel_id = frame.id;
                                }
                            }
                            ChaosBehavior::HangOnCompactWithDelayedStaleEof => {
                                op_started.notify_waiters();
                            }
                            ChaosBehavior::CompactEmitsTerminalUpdateThenHangs => {
                                let notif = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "acp-chaos-sid",
                                        "update": {
                                            "sessionUpdate": "compaction_update",
                                            "status": "completed",
                                            "summary": "Premature terminal update before hung RPC"
                                        }
                                    }
                                });
                                let _ = server_write
                                    .write_all(format!("{notif}\n").as_bytes())
                                    .await;
                                let _ = server_write.flush().await;
                                op_started.notify_waiters();
                                // Hang `_polyglot/compact` RPC forever ignoring `session/cancel`.
                            }
                            ChaosBehavior::DropPeerMidCompactRpc => {
                                op_started.notify_waiters();
                                // Drop writer immediately without replying -> triggers EOF / PeerEvent::Closed.
                                drop(server_write);
                                return;
                            }
                            ChaosBehavior::DaemonYieldThenResolveDuringCompact => {
                                op_started.notify_waiters();
                                // First send the stale detached Turn 1 `end_turn` response while
                                // compaction is actively running; delay compaction response so a
                                // queued follow-up prompt arrives before compaction completes.
                                if let Some(old_id) = detached_prompt_id.take() {
                                    let stale_resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": old_id,
                                        "result": { "stopReason": "end_turn" }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{stale_resp}\n").as_bytes())
                                        .await;
                                }
                                tokio::time::sleep(Duration::from_millis(80)).await;
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "summary": "Compact finished after detached daemon" }
                                });
                                let _ =
                                    server_write.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                            _ => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "summary": "Healthy compact summary" }
                                });
                                let _ =
                                    server_write.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                        },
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
                            let is_slash_compact = text.starts_with("/compact");
                            if is_slash_compact {
                                match behavior {
                                    ChaosBehavior::HangOnSlashCompact { ignore_cancel } => {
                                        op_started.notify_waiters();
                                        if !ignore_cancel {
                                            pending_cancel_id = frame.id;
                                        }
                                        continue;
                                    }
                                    ChaosBehavior::SlashCompactRequestsPermissionThenHangs => {
                                        let tc_notif = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-chaos-sid",
                                                "update": {
                                                    "sessionUpdate": "tool_call",
                                                    "toolCallId": "tc-compact-perm",
                                                    "title": "Summarize workspace",
                                                    "kind": "other",
                                                    "status": "in_progress"
                                                }
                                            }
                                        });
                                        let _ = server_write
                                            .write_all(format!("{tc_notif}\n").as_bytes())
                                            .await;
                                        let perm_req = json!({
                                            "jsonrpc": "2.0",
                                            "id": 9001,
                                            "method": "session/request_permission",
                                            "params": {
                                                "sessionId": "acp-chaos-sid",
                                                "toolCall": {
                                                    "toolCallId": "tc-compact-perm",
                                                    "title": "Summarize workspace",
                                                    "kind": "other"
                                                },
                                                "options": [
                                                    { "optionId": "allow_once", "name": "Allow", "kind": "allow_once" }
                                                ]
                                            }
                                        });
                                        let _ = server_write
                                            .write_all(format!("{perm_req}\n").as_bytes())
                                            .await;
                                        op_started.notify_waiters();
                                        continue;
                                    }
                                    ChaosBehavior::DropPeerMidSlashCompact => {
                                        op_started.notify_waiters();
                                        drop(server_write);
                                        return;
                                    }
                                    _ => {
                                        let resp = json!({
                                            "jsonrpc": "2.0",
                                            "id": frame.id,
                                            "result": { "stopReason": "end_turn" }
                                        });
                                        let _ = server_write
                                            .write_all(format!("{resp}\n").as_bytes())
                                            .await;
                                        continue;
                                    }
                                }
                            }

                            match behavior {
                                ChaosBehavior::HangOnPromptTurn { ignore_cancel } => {
                                    // Emit an in-progress tool call and streaming text so we also
                                    // verify every open entry settles cleanly on timeout/cancel.
                                    for upd in [
                                        json!({
                                            "sessionUpdate": "tool_call",
                                            "toolCallId": "tc-hung-1",
                                            "title": "Slow network tool",
                                            "kind": "other",
                                            "status": "in_progress"
                                        }),
                                        json!({
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": "Partial stream..." }
                                        }),
                                    ] {
                                        let notif = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-chaos-sid",
                                                "update": upd
                                            }
                                        });
                                        let _ = server_write
                                            .write_all(format!("{notif}\n").as_bytes())
                                            .await;
                                    }
                                    op_started.notify_waiters();
                                    if !ignore_cancel {
                                        pending_cancel_id = frame.id;
                                    }
                                }
                                ChaosBehavior::HangOnPromptTurnNoTools { ignore_cancel } => {
                                    let notif = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-chaos-sid",
                                            "update": {
                                                "sessionUpdate": "agent_message_chunk",
                                                "content": { "type": "text", "text": "Streaming without tools..." }
                                            }
                                        }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{notif}\n").as_bytes())
                                        .await;
                                    op_started.notify_waiters();
                                    if !ignore_cancel {
                                        pending_cancel_id = frame.id;
                                    }
                                }
                                ChaosBehavior::DropPeerMidPromptTurn => {
                                    for upd in [
                                        json!({
                                            "sessionUpdate": "tool_call",
                                            "toolCallId": "tc-drop-1",
                                            "title": "Interrupted tool",
                                            "kind": "other",
                                            "status": "in_progress"
                                        }),
                                        json!({
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": "Half reply..." }
                                        }),
                                    ] {
                                        let notif = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-chaos-sid",
                                                "update": upd
                                            }
                                        });
                                        let _ = server_write
                                            .write_all(format!("{notif}\n").as_bytes())
                                            .await;
                                    }
                                    op_started.notify_waiters();
                                    drop(server_write);
                                    return;
                                }
                                ChaosBehavior::ReactiveDaemonWakeupWithFailedToolHang {
                                    ignore_cancel,
                                } if !reactive_wakeup_triggered => {
                                    reactive_wakeup_triggered = true;
                                    // Step 1: Launch an `IsDaemon: true` background command, emit
                                    // assistant text + `turnUsage` so `acpd-core` yields cleanly to
                                    // `Idle` while holding the detached `session/prompt` RPC open.
                                    for upd in [
                                        json!({
                                            "sessionUpdate": "tool_call",
                                            "toolCallId": "tc-daemon-1",
                                            "title": "run_command",
                                            "kind": "execute",
                                            "status": "in_progress",
                                            "rawInput": {
                                                "CommandLine": "sleep 999",
                                                "IsDaemon": true
                                            }
                                        }),
                                        json!({
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": {
                                                "type": "text",
                                                "text": "Background daemon started."
                                            }
                                        }),
                                        json!({
                                            "sessionUpdate": "usage_update",
                                            "used": 1200,
                                            "size": 200000,
                                            "_meta": {
                                                "turnUsage": {
                                                    "inputTokens": 1000,
                                                    "outputTokens": 200,
                                                    "totalTokens": 1200
                                                }
                                            }
                                        }),
                                    ] {
                                        let notif = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-chaos-sid",
                                                "update": upd
                                            }
                                        });
                                        let _ = server_write
                                            .write_all(format!("{notif}\n").as_bytes())
                                            .await;
                                    }
                                    // Wait past `background_yield_debounce` so the session yields to
                                    // `Idle` before external `SIGKILL` triggers a reactive wakeup.
                                    tokio::time::sleep(Duration::from_millis(60)).await;
                                    // Step 2: Reactive wakeup with NO new `user_prompt` — tool
                                    // enters `in_progress` (waking session back to `Running`), then
                                    // transitions to `failed`, while `session/prompt` hangs forever.
                                    for upd in [
                                        json!({
                                            "sessionUpdate": "tool_call",
                                            "toolCallId": "tc-wakeup-1",
                                            "title": "run_command",
                                            "kind": "execute",
                                            "status": "in_progress"
                                        }),
                                        json!({
                                            "sessionUpdate": "tool_call_update",
                                            "toolCallId": "tc-wakeup-1",
                                            "status": "failed"
                                        }),
                                    ] {
                                        let notif = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-chaos-sid",
                                                "update": upd
                                            }
                                        });
                                        let _ = server_write
                                            .write_all(format!("{notif}\n").as_bytes())
                                            .await;
                                    }
                                    op_started.notify_waiters();
                                    if !ignore_cancel {
                                        pending_cancel_id = frame.id;
                                    }
                                }
                                ChaosBehavior::DaemonYieldThenResolveDuringCompact
                                    if !reactive_wakeup_triggered =>
                                {
                                    reactive_wakeup_triggered = true;
                                    detached_prompt_id = frame.id;
                                    for upd in [
                                        json!({
                                            "sessionUpdate": "tool_call",
                                            "toolCallId": "tc-daemon-compact",
                                            "title": "run_command",
                                            "kind": "execute",
                                            "status": "in_progress",
                                            "rawInput": {
                                                "CommandLine": "sleep 999",
                                                "IsDaemon": true
                                            }
                                        }),
                                        json!({
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": {
                                                "type": "text",
                                                "text": "Daemon launched."
                                            }
                                        }),
                                        json!({
                                            "sessionUpdate": "usage_update",
                                            "used": 1200,
                                            "size": 200000,
                                            "_meta": {
                                                "turnUsage": {
                                                    "inputTokens": 1000,
                                                    "outputTokens": 200,
                                                    "totalTokens": 1200
                                                }
                                            }
                                        }),
                                    ] {
                                        let notif = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-chaos-sid",
                                                "update": upd
                                            }
                                        });
                                        let _ = server_write
                                            .write_all(format!("{notif}\n").as_bytes())
                                            .await;
                                    }
                                    // Hold `detached_prompt_id` open until `_polyglot/compact`.
                                }
                                ChaosBehavior::DaemonYieldThenPermissionAndResolve {
                                    ref release,
                                } if !reactive_wakeup_triggered => {
                                    reactive_wakeup_triggered = true;
                                    for upd in [
                                        json!({
                                            "sessionUpdate": "tool_call",
                                            "toolCallId": "tc-daemon-perm",
                                            "title": "run_command",
                                            "kind": "execute",
                                            "status": "in_progress",
                                            "rawInput": {
                                                "CommandLine": "sleep 999",
                                                "IsDaemon": true
                                            }
                                        }),
                                        json!({
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": {
                                                "type": "text",
                                                "text": "Daemon running."
                                            }
                                        }),
                                        json!({
                                            "sessionUpdate": "usage_update",
                                            "used": 1200,
                                            "size": 200000,
                                            "_meta": {
                                                "turnUsage": {
                                                    "inputTokens": 1000,
                                                    "outputTokens": 200,
                                                    "totalTokens": 1200
                                                }
                                            }
                                        }),
                                    ] {
                                        let notif = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-chaos-sid",
                                                "update": upd
                                            }
                                        });
                                        let _ = server_write
                                            .write_all(format!("{notif}\n").as_bytes())
                                            .await;
                                    }
                                    // Wait past `background_yield_debounce` so Turn 1 yields to
                                    // the detached background waiter, then trigger a reactive
                                    // wakeup (`Idle -> Running`) followed by an unresolved
                                    // permission request and wait for the test to release `end_turn`.
                                    tokio::time::sleep(Duration::from_millis(60)).await;
                                    let wakeup_tc = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-chaos-sid",
                                            "update": {
                                                "sessionUpdate": "tool_call",
                                                "toolCallId": "tc-daemon-perm-req",
                                                "title": "Detached permission request",
                                                "kind": "other",
                                                "status": "in_progress"
                                            }
                                        }
                                    });
                                    let perm_req = json!({
                                        "jsonrpc": "2.0",
                                        "id": 9012,
                                        "method": "session/request_permission",
                                        "params": {
                                            "sessionId": "acp-chaos-sid",
                                            "toolCall": {
                                                "toolCallId": "tc-daemon-perm-req",
                                                "title": "Detached permission request",
                                                "kind": "other"
                                            },
                                            "options": [
                                                { "optionId": "allow_once", "name": "Allow", "kind": "allow_once" }
                                            ]
                                        }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{wakeup_tc}\n{perm_req}\n").as_bytes())
                                        .await;
                                    let _ = server_write.flush().await;
                                    op_started.notify_waiters();
                                    release.notified().await;
                                    let daemon_done = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-chaos-sid",
                                            "update": {
                                                "sessionUpdate": "tool_call_update",
                                                "toolCallId": "tc-daemon-perm",
                                                "status": "completed"
                                            }
                                        }
                                    });
                                    let resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": frame.id,
                                        "result": { "stopReason": "end_turn" }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{daemon_done}\n{resp}\n").as_bytes())
                                        .await;
                                    let _ = server_write.flush().await;
                                }
                                ChaosBehavior::DaemonYieldThenHangNextTurn
                                    if !reactive_wakeup_triggered =>
                                {
                                    reactive_wakeup_triggered = true;
                                    for upd in [
                                        json!({
                                            "sessionUpdate": "tool_call",
                                            "toolCallId": "tc-daemon-hang-next",
                                            "title": "run_command",
                                            "kind": "execute",
                                            "status": "in_progress",
                                            "rawInput": {
                                                "CommandLine": "sleep 999",
                                                "IsDaemon": true
                                            }
                                        }),
                                        json!({
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": {
                                                "type": "text",
                                                "text": "Daemon running before hung turn 2."
                                            }
                                        }),
                                        json!({
                                            "sessionUpdate": "usage_update",
                                            "used": 1200,
                                            "size": 200000,
                                            "_meta": {
                                                "turnUsage": {
                                                    "inputTokens": 1000,
                                                    "outputTokens": 200,
                                                    "totalTokens": 1200
                                                }
                                            }
                                        }),
                                    ] {
                                        let notif = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-chaos-sid",
                                                "update": upd
                                            }
                                        });
                                        let _ = server_write
                                            .write_all(format!("{notif}\n").as_bytes())
                                            .await;
                                    }
                                    // Hold Turn 1 open; Turn 2 will hit the second branch below and hang.
                                }
                                ChaosBehavior::DaemonYieldThenHangNextTurn => {
                                    op_started.notify_waiters();
                                    // Hang Turn 2 forever ignoring cancel.
                                }
                                ChaosBehavior::RequestPermissionThenDropPeer => {
                                    let perm_req = json!({
                                        "jsonrpc": "2.0",
                                        "id": 9002,
                                        "method": "session/request_permission",
                                        "params": {
                                            "sessionId": "acp-chaos-sid",
                                            "toolCall": {
                                                "toolCallId": "tc-perm-eof",
                                                "title": "Needs approval before EOF",
                                                "kind": "other"
                                            },
                                            "options": [
                                                { "optionId": "allow_once", "name": "Allow", "kind": "allow_once" }
                                            ]
                                        }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{perm_req}\n").as_bytes())
                                        .await;
                                    op_started.notify_waiters();
                                    tokio::time::sleep(Duration::from_millis(60)).await;
                                    drop(server_write);
                                    return;
                                }
                                _ => {
                                    let notif = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": "acp-chaos-sid",
                                            "update": {
                                                "sessionUpdate": "agent_message_chunk",
                                                "content": {
                                                    "type": "text",
                                                    "text": format!("Recovered reply to: {text}")
                                                }
                                            }
                                        }
                                    });
                                    let resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": frame.id,
                                        "result": { "stopReason": "end_turn" }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{notif}\n{resp}\n").as_bytes())
                                        .await;
                                }
                            }
                        }
                        "session/cancel" => {
                            if let Some(id) = pending_cancel_id.take() {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "stopReason": "cancelled" }
                                });
                                let _ =
                                    server_write.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                        }
                        _ => {
                            if frame.id.is_some() {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": {}
                                });
                                let _ =
                                    server_write.write_all(format!("{resp}\n").as_bytes()).await;
                            }
                        }
                    }
                }
                if matches!(behavior, ChaosBehavior::HangOnCompactWithDelayedStaleEof) {
                    // Delay dropping `server_write` after client stdin closes so the stale
                    // `PeerEvent::Closed` races directly against the newly spawned Peer #2.
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
                drop(server_write);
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

async fn make_chaos_engine(
    behaviors: Vec<ChaosBehavior>,
    healthy_advertise_rpc: bool,
    timeouts: TimeoutBudget,
) -> (AcpdEngine, broadcast::Receiver<Envelope>, Arc<Notify>) {
    let manifest = load_provider_manifest_str(
        include_str!("../../../../../spec/providers/antigravity.yaml"),
        "antigravity.yaml",
    )
    .expect("load agy manifest");
    let (factory, op_started) = ChaosTransportFactory::new(behaviors, healthy_advertise_rpc);
    let runtime = RuntimeConfig {
        timeouts,
        ..RuntimeConfig::default()
    };
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            manifests: vec![manifest],
            coalesce_window_ms: 1,
            runtime,
            ..EngineConfig::default()
        },
        Arc::new(factory),
    )
    .await
    .expect("chaos engine");
    let rx = engine.subscribe_events();
    (engine, rx, op_started)
}

async fn create_session(engine: &AcpdEngine, session_id: &str) {
    engine
        .handle_envelope(Envelope::new(
            format!("create-{session_id}"),
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": session_id,
                "agentId": "agy",
                "workspacePath": "/tmp/chaos-ws"
            }),
        ))
        .await;
}

async fn wait_for_correlation(
    rx: &mut broadcast::Receiver<Envelope>,
    corr_id: &str,
    label: &str,
) -> Envelope {
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            match rx.recv().await {
                Ok(ev) if ev.correlation_id.as_deref() == Some(corr_id) => return ev,
                Ok(_) => continue,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(err) => panic!("event stream closed waiting for {label}: {err}"),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out (>1s) waiting for reply to {label}"))
}

async fn wait_until_session_settled(engine: &AcpdEngine, session_id: &str, scenario: &str) {
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let settled = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(session_id).expect("session exists");
                !sess.compacting
                    && sess.active_compaction_gen.is_none()
                    && sess.active_compaction_cancel.is_none()
                    && sess.active_turn_cancel.is_none()
                    && !sess.state.usage.compaction_in_progress
                    && matches!(
                        sess.state.header.status,
                        SessionStatus::Idle | SessionStatus::Error
                    )
            };
            if settled {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("LIVENESS VIOLATION [{scenario}]: session failed to settle/unlock within 1s")
    });
}

/// Core generic liveness invariant verifier.
///
/// Any deadlock, leaked `compacting` flag, unsettled `in_progress` entry, or permanently
/// wedged `queued_prompts` queue WILL fail this assertion immediately.
async fn assert_session_recovers_and_accepts_followup(
    engine: &AcpdEngine,
    rx: &mut broadcast::Receiver<Envelope>,
    session_id: &str,
    scenario: &str,
) {
    // 1. Bounded convergence to a terminal non-busy state with zero held locks.
    wait_until_session_settled(engine, session_id, scenario).await;

    // 2. Hard state-machine invariant: ZERO active/in-progress mainline entries remain.
    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get(session_id).expect("session exists");
        assert!(
            !sess.compacting,
            "LIVENESS VIOLATION [{scenario}]: sess.compacting remained true"
        );
        assert!(
            !sess.state.usage.compaction_in_progress,
            "LIVENESS VIOLATION [{scenario}]: usage.compaction_in_progress remained true"
        );
        assert!(
            !sess.semantic.has_active_foreground_tools(),
            "LIVENESS VIOLATION [{scenario}]: stale semantic active_foreground tools remained after recovery"
        );
        assert!(
            sess.pending_compaction.is_none(),
            "LIVENESS VIOLATION [{scenario}]: pending_compaction remained stranded after recovery"
        );
        assert!(
            sess.steer_phase == SteerPhase::Idle && sess.steer_buffer.is_empty(),
            "LIVENESS VIOLATION [{scenario}]: steer state remained active after recovery (phase={:?}, buffered={})",
            sess.steer_phase,
            sess.steer_buffer.len()
        );
        for entry in &sess.state.entries {
            match entry {
                TranscriptEntry::Compaction { id, status, .. } => {
                    assert_ne!(
                        *status,
                        CompactionStatus::InProgress,
                        "LIVENESS VIOLATION [{scenario}]: compaction entry {id} stuck in_progress"
                    );
                }
                TranscriptEntry::ToolCall { id, status, .. } => {
                    assert!(
                        !matches!(status, ToolCallStatus::Pending | ToolCallStatus::InProgress),
                        "LIVENESS VIOLATION [{scenario}]: tool_call {id} stuck in {status:?}"
                    );
                }
                TranscriptEntry::AssistantMessage {
                    id, is_streaming, ..
                } => {
                    assert!(
                        !*is_streaming,
                        "LIVENESS VIOLATION [{scenario}]: assistant_message {id} stuck streaming"
                    );
                }
                TranscriptEntry::Thought {
                    id, completed_at, ..
                } => {
                    assert!(
                        completed_at.is_some(),
                        "LIVENESS VIOLATION [{scenario}]: thought {id} missing completed_at"
                    );
                }
                _ => {}
            }
        }
    }

    // 3. Mutating control commands MUST be accepted (never rejected with session_busy / already_compacting).
    let cfg_corr = format!("cfg-probe-{scenario}");
    engine
        .handle_envelope(Envelope::new(
            cfg_corr.clone(),
            "session.config.set",
            now_rfc3339(),
            json!({
                "sessionId": session_id,
                "configId": "model",
                "value": "m2"
            }),
        ))
        .await;
    let cfg_reply = wait_for_correlation(rx, &cfg_corr, &format!("{scenario}:config.set")).await;
    assert_eq!(
        cfg_reply.message_type, "ack",
        "LIVENESS VIOLATION [{scenario}]: session.config.set rejected after recovery: {cfg_reply:?}"
    );

    let upd_corr = format!("upd-probe-{scenario}");
    engine
        .handle_envelope(Envelope::new(
            upd_corr.clone(),
            "session.update",
            now_rfc3339(),
            json!({
                "sessionId": session_id,
                "title": format!("Recovered {scenario}")
            }),
        ))
        .await;
    let upd_reply =
        wait_for_correlation(rx, &upd_corr, &format!("{scenario}:session.update")).await;
    assert_eq!(
        upd_reply.message_type, "ack",
        "LIVENESS VIOLATION [{scenario}]: session.update rejected after recovery: {upd_reply:?}"
    );

    // 4. Fresh `prompt.send` MUST be accepted (NOT wedged in queue) and complete end-to-end.
    let prompt_corr = format!("prompt-probe-{scenario}");
    let probe_text = format!("probe after {scenario}");
    engine
        .handle_envelope(Envelope::new(
            prompt_corr.clone(),
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": session_id,
                "prompt": probe_text
            }),
        ))
        .await;
    let prompt_reply =
        wait_for_correlation(rx, &prompt_corr, &format!("{scenario}:prompt.send")).await;
    assert_eq!(
        prompt_reply.message_type, "ack",
        "LIVENESS VIOLATION [{scenario}]: follow-up prompt.send errored: {prompt_reply:?}"
    );
    assert_eq!(
        prompt_reply.payload["detail"],
        json!("accepted"),
        "LIVENESS VIOLATION [{scenario}]: follow-up prompt was NOT accepted immediately (got {:?})",
        prompt_reply.payload["detail"]
    );

    // Wait for follow-up prompt to finish and verify the healthy assistant reply landed.
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(session_id).expect("session exists");
                sess.state.header.status == SessionStatus::Idle
                    && sess.state.entries.iter().any(|e| match e {
                        TranscriptEntry::AssistantMessage {
                            text, is_streaming, ..
                        } => !*is_streaming && text.contains(&probe_text),
                        _ => false,
                    })
            };
            if done {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("LIVENESS VIOLATION [{scenario}]: follow-up prompt did not complete within 1s")
    });

    // 5. Re-invoking `session.compact` after recovery MUST succeed (never `already_compacting`).
    let cmp_corr = format!("compact-probe-{scenario}");
    engine
        .handle_envelope(Envelope::new(
            cmp_corr.clone(),
            "session.compact",
            now_rfc3339(),
            json!({ "sessionId": session_id }),
        ))
        .await;
    let cmp_reply =
        wait_for_correlation(rx, &cmp_corr, &format!("{scenario}:session.compact")).await;
    assert_eq!(
        cmp_reply.message_type, "ack",
        "LIVENESS VIOLATION [{scenario}]: follow-up session.compact rejected: {cmp_reply:?}"
    );
    wait_until_session_settled(engine, session_id, &format!("{scenario}:post-compact")).await;
}

#[tokio::test]
async fn chaos_matrix_timeout_never_deadlocks_compaction_or_prompt() {
    let short_timeouts = TimeoutBudget {
        compaction: Duration::from_millis(100),
        session_setup: Duration::from_millis(100),
        cancel_grace: Duration::from_millis(50),
        control_rpc: Duration::from_millis(100),
        prompt_turn: Some(Duration::from_millis(120)),
        ..TimeoutBudget::default()
    };

    enum OpKind {
        Compact,
        Prompt,
    }

    let cases = [
        (
            "compact_rpc_hang_timeout",
            ChaosBehavior::HangOnCompactRpc {
                ignore_cancel: true,
            },
            true,
            OpKind::Compact,
        ),
        (
            "slash_compact_hang_timeout",
            ChaosBehavior::HangOnSlashCompact {
                ignore_cancel: true,
            },
            false,
            OpKind::Compact,
        ),
        (
            "cold_compact_session_setup_timeout",
            ChaosBehavior::HangOnSessionSetup,
            true,
            OpKind::Compact,
        ),
        (
            "prompt_turn_hang_timeout",
            ChaosBehavior::HangOnPromptTurn {
                ignore_cancel: true,
            },
            true,
            OpKind::Prompt,
        ),
    ];

    for (name, fault, healthy_rpc, op) in cases {
        let (engine, mut rx, _started) =
            make_chaos_engine(vec![fault], healthy_rpc, short_timeouts.clone()).await;
        let sid = format!("sess-{name}");
        create_session(&engine, &sid).await;

        match op {
            OpKind::Compact => {
                engine
                    .handle_envelope(Envelope::new(
                        format!("trigger-{name}"),
                        "session.compact",
                        now_rfc3339(),
                        json!({ "sessionId": sid }),
                    ))
                    .await;
            }
            OpKind::Prompt => {
                engine
                    .handle_envelope(Envelope::new(
                        format!("trigger-{name}"),
                        "prompt.send",
                        now_rfc3339(),
                        json!({ "sessionId": sid, "prompt": "trigger hang" }),
                    ))
                    .await;
            }
        }

        assert_session_recovers_and_accepts_followup(&engine, &mut rx, &sid, name).await;
    }
}

#[tokio::test]
async fn chaos_matrix_user_cancel_breaks_unresponsive_hang_within_grace() {
    // Use long compaction/prompt timeouts so recovery MUST come from `prompt.cancel`
    // + `cancel_grace`, NOT from the outer timeout watchdog.
    let cancel_timeouts = TimeoutBudget {
        compaction: Duration::from_secs(30),
        session_setup: Duration::from_secs(30),
        cancel_grace: Duration::from_millis(60),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(30)),
        ..TimeoutBudget::default()
    };

    enum OpKind {
        Compact,
        Prompt,
    }

    let cases = [
        (
            "cancel_unresponsive_compact_rpc",
            ChaosBehavior::HangOnCompactRpc {
                ignore_cancel: true,
            },
            true,
            OpKind::Compact,
        ),
        (
            "cancel_unresponsive_slash_compact",
            ChaosBehavior::HangOnSlashCompact {
                ignore_cancel: true,
            },
            false,
            OpKind::Compact,
        ),
        (
            "cancel_unresponsive_prompt_turn",
            ChaosBehavior::HangOnPromptTurn {
                ignore_cancel: true,
            },
            true,
            OpKind::Prompt,
        ),
        (
            "cancel_hung_cold_connect_prompt",
            ChaosBehavior::HangOnSessionSetup,
            true,
            OpKind::Prompt,
        ),
    ];

    for (name, fault, healthy_rpc, op) in cases {
        let (engine, mut rx, op_started) =
            make_chaos_engine(vec![fault], healthy_rpc, cancel_timeouts.clone()).await;
        let sid = format!("sess-{name}");
        create_session(&engine, &sid).await;

        let notified = op_started.notified();
        match op {
            OpKind::Compact => {
                engine
                    .handle_envelope(Envelope::new(
                        format!("trigger-{name}"),
                        "session.compact",
                        now_rfc3339(),
                        json!({ "sessionId": sid }),
                    ))
                    .await;
            }
            OpKind::Prompt => {
                engine
                    .handle_envelope(Envelope::new(
                        format!("trigger-{name}"),
                        "prompt.send",
                        now_rfc3339(),
                        json!({ "sessionId": sid, "prompt": "trigger hang" }),
                    ))
                    .await;
            }
        }
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .unwrap_or_else(|_| panic!("{name}: hung operation never reached upstream"));

        let cancel_corr = format!("cancel-{name}");
        engine
            .handle_envelope(Envelope::new(
                cancel_corr.clone(),
                "prompt.cancel",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let cancel_ack = wait_for_correlation(&mut rx, &cancel_corr, name).await;
        assert_eq!(cancel_ack.message_type, "ack");

        assert_session_recovers_and_accepts_followup(&engine, &mut rx, &sid, name).await;
    }
}

#[tokio::test]
async fn chaos_matrix_abrupt_peer_close_unconditionally_releases_all_locks() {
    // Long timeouts ensure recovery MUST happen immediately via `PeerEvent::Closed`.
    let peer_close_timeouts = TimeoutBudget {
        compaction: Duration::from_secs(30),
        session_setup: Duration::from_secs(30),
        cancel_grace: Duration::from_secs(5),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(30)),
        ..TimeoutBudget::default()
    };

    enum OpKind {
        Compact,
        Prompt,
    }

    let cases = [
        (
            "peer_close_mid_compact_rpc",
            ChaosBehavior::DropPeerMidCompactRpc,
            true,
            OpKind::Compact,
        ),
        (
            "peer_close_mid_slash_compact",
            ChaosBehavior::DropPeerMidSlashCompact,
            false,
            OpKind::Compact,
        ),
        (
            "peer_close_mid_prompt_turn",
            ChaosBehavior::DropPeerMidPromptTurn,
            true,
            OpKind::Prompt,
        ),
    ];

    for (name, fault, healthy_rpc, op) in cases {
        let (engine, mut rx, _started) =
            make_chaos_engine(vec![fault], healthy_rpc, peer_close_timeouts.clone()).await;
        let sid = format!("sess-{name}");
        create_session(&engine, &sid).await;

        match op {
            OpKind::Compact => {
                engine
                    .handle_envelope(Envelope::new(
                        format!("trigger-{name}"),
                        "session.compact",
                        now_rfc3339(),
                        json!({ "sessionId": sid }),
                    ))
                    .await;
            }
            OpKind::Prompt => {
                engine
                    .handle_envelope(Envelope::new(
                        format!("trigger-{name}"),
                        "prompt.send",
                        now_rfc3339(),
                        json!({ "sessionId": sid, "prompt": "trigger drop" }),
                    ))
                    .await;
            }
        }

        assert_session_recovers_and_accepts_followup(&engine, &mut rx, &sid, name).await;
    }
}

#[tokio::test]
async fn chaos_force_steer_and_disconnect_unlock_hung_compaction() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(30),
        session_setup: Duration::from_secs(30),
        cancel_grace: Duration::from_millis(60),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(30)),
        ..TimeoutBudget::default()
    };

    // Case A: `force_interrupt` steer breaks out of hung compaction and runs the steered prompt!
    {
        let (engine, mut rx, op_started) = make_chaos_engine(
            vec![ChaosBehavior::HangOnCompactRpc {
                ignore_cancel: true,
            }],
            true,
            timeouts.clone(),
        )
        .await;
        let sid = "sess-force-steer-compact";
        create_session(&engine, sid).await;

        let notified = op_started.notified();
        engine
            .handle_envelope(Envelope::new(
                "cmp-steer",
                "session.compact",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .expect("compaction reached upstream");

        engine
            .handle_envelope(Envelope::new(
                "steer-1",
                "prompt.send",
                now_rfc3339(),
                json!({
                    "sessionId": sid,
                    "prompt": "urgent steer takeover",
                    "dispatchMode": "steer",
                    "forceInterrupt": true
                }),
            ))
            .await;
        let steer_ack = wait_for_correlation(&mut rx, "steer-1", "force-steer").await;
        assert_eq!(steer_ack.message_type, "ack");
        assert_eq!(steer_ack.payload["detail"], json!("steer_cancelling"));

        // Steered prompt must execute on fresh healthy connection after `cancel_grace`.
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let done = {
                    let map = engine.inner.sessions.lock().await;
                    let sess = map.get(sid).unwrap();
                    !sess.compacting
                        && sess.state.header.status == SessionStatus::Idle
                        && sess.state.entries.iter().any(|e| match e {
                            TranscriptEntry::AssistantMessage {
                                text, is_streaming, ..
                            } => !*is_streaming && text.contains("urgent steer takeover"),
                            _ => false,
                        })
                };
                if done {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("force_interrupt steer failed to unlock hung compaction and execute steered turn");

        assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_force_steer")
            .await;
    }

    // Case B: `session.disconnect` (non-evict) during hung compaction unconditionally unlocks.
    {
        let (engine, mut rx, op_started) = make_chaos_engine(
            vec![ChaosBehavior::HangOnCompactRpc {
                ignore_cancel: true,
            }],
            true,
            timeouts,
        )
        .await;
        let sid = "sess-disconnect-compact";
        create_session(&engine, sid).await;

        let notified = op_started.notified();
        engine
            .handle_envelope(Envelope::new(
                "cmp-disc",
                "session.compact",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .expect("compaction reached upstream");

        engine
            .handle_envelope(Envelope::new(
                "disc-now",
                "session.disconnect",
                now_rfc3339(),
                json!({ "sessionId": sid, "evict": false }),
            ))
            .await;
        let disc_ack = wait_for_correlation(&mut rx, "disc-now", "session.disconnect").await;
        assert_eq!(disc_ack.message_type, "ack");

        assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_disconnect")
            .await;
    }
}

#[tokio::test]
async fn cold_hydrate_never_resurrects_active_mainline_entries() {
    let (engine, mut rx, _started) =
        make_chaos_engine(vec![], true, TimeoutBudget::default()).await;
    let sid = "sess-cold-hydrate-invariant";

    engine
        .handle_envelope(Envelope::new(
            "hyd-1",
            "session.hydrate",
            now_rfc3339(),
            json!({
                "sessionId": sid,
                "agentId": "agy",
                "workspacePath": "/tmp/chaos-ws",
                "title": "Cold Restored",
                "usage": {
                    "contextUsed": 50000,
                    "contextSize": 200000,
                    "compactionInProgress": true
                },
                "entries": [
                    {
                        "id": "c1",
                        "type": "compaction",
                        "timestamp": "2026-12-24T00:00:00Z",
                        "status": "in_progress",
                        "trigger": "manual"
                    },
                    {
                        "id": "t1",
                        "type": "tool_call",
                        "timestamp": "2026-12-24T00:00:01Z",
                        "toolCallId": "call-1",
                        "title": "bash",
                        "status": "in_progress"
                    },
                    {
                        "id": "m1",
                        "type": "assistant_message",
                        "timestamp": "2026-12-24T00:00:02Z",
                        "text": "interrupted stream",
                        "isStreaming": true
                    },
                    {
                        "id": "th1",
                        "type": "thought",
                        "timestamp": "2026-12-24T00:00:03Z",
                        "text": "interrupted thought",
                        "startedAt": "2026-12-24T00:00:03Z"
                    }
                ]
            }),
        ))
        .await;
    let hyd_ack = wait_for_correlation(&mut rx, "hyd-1", "session.hydrate").await;
    assert_eq!(hyd_ack.message_type, "ack");

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "cold_hydrate").await;
}

/// Reactive background-wakeup regression invariant:
/// An `IsDaemon: true` background command yields cleanly to `Idle`, then an external kill
/// triggers a Reactive Wakeup (NO new `user_prompt`) whose `tool_call` transitions to `failed`
/// while upstream never emits `PromptResponse`.
///
/// Clicking `prompt.cancel` (including repeated clicks) MUST force-settle the session back to
/// `Idle` (`Cancelled`) within `cancel_grace` and accept follow-up config/prompt/compact calls.
#[tokio::test]
async fn chaos_reactive_background_wakeup_with_failed_tool_recovers_on_cancel() {
    for ignore_cancel in [false, true] {
        let scenario = if ignore_cancel {
            "reactive_wakeup_failed_tool_ignore_cancel"
        } else {
            "reactive_wakeup_failed_tool_coop_cancel"
        };
        let timeouts = TimeoutBudget {
            session_setup: Duration::from_millis(200),
            compaction: Duration::from_secs(10),
            cancel_grace: Duration::from_millis(80),
            control_rpc: Duration::from_millis(300),
            prompt_turn: None,
            background_yield_debounce: Duration::from_millis(15),
            ..TimeoutBudget::default()
        };
        let (engine, mut rx, op_started) = make_chaos_engine(
            vec![ChaosBehavior::ReactiveDaemonWakeupWithFailedToolHang { ignore_cancel }],
            true,
            timeouts,
        )
        .await;
        let sid = format!("sess-{scenario}");
        create_session(&engine, &sid).await;

        let notified = op_started.notified();
        engine
            .handle_envelope(Envelope::new(
                format!("start-{scenario}"),
                "prompt.send",
                now_rfc3339(),
                json!({ "sessionId": sid, "prompt": "start background daemon" }),
            ))
            .await;
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .expect("reactive wakeup reached failed tool state");

        // Wait until the reactive wakeup has transitioned the session into `Running` AND
        // patched `tc-wakeup-1` to `Failed` (exact reactive-wakeup deadlock precondition), AND
        // assert `detached_bg_wait_gen.is_some()` to prove we genuinely exercised the detached
        // reactive-wakeup path (not foreground).
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let ready = {
                    let map = engine.inner.sessions.lock().await;
                    let sess = map.get(&sid).unwrap();
                    sess.detached_bg_wait_gen.is_some()
                        && sess.state.header.status == SessionStatus::Running
                        && sess.state.entries.iter().any(|e| {
                            matches!(
                                e,
                                TranscriptEntry::ToolCall {
                                    tool_call_id,
                                    status: ToolCallStatus::Failed,
                                    ..
                                } if tool_call_id == "tc-wakeup-1"
                            )
                        })
                };
                if ready {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("session entered detached reactive wakeup Running + failed tool_call state");

        // Fire user Cancel AND a duplicate second Cancel click (repro of clicking Stop repeatedly).
        for idx in 1..=2 {
            let cancel_corr = format!("cancel-{scenario}-{idx}");
            engine
                .handle_envelope(Envelope::new(
                    cancel_corr.clone(),
                    "prompt.cancel",
                    now_rfc3339(),
                    json!({ "sessionId": sid }),
                ))
                .await;
            let ack = wait_for_correlation(&mut rx, &cancel_corr, scenario).await;
            assert_eq!(ack.message_type, "ack");
        }

        assert_session_recovers_and_accepts_followup(&engine, &mut rx, &sid, scenario).await;
    }
}

/// Universal Cancel Safety Watchdog invariant:
/// Even if a session ever becomes stranded in `Running` / `Connecting` / `NeedsPermission`
/// WITHOUT any active foreground or background cancel channel (`active_turn_cancel == None` and
/// `active_compaction_cancel == None`), `prompt.cancel` MUST still force-settle the session
/// back to `Idle` within `cancel_grace` (whether a wedged live peer exists or not).
#[tokio::test]
async fn chaos_orphaned_running_session_without_waiter_recovers_on_cancel() {
    let timeouts = TimeoutBudget {
        session_setup: Duration::from_millis(200),
        compaction: Duration::from_secs(10),
        cancel_grace: Duration::from_millis(60),
        control_rpc: Duration::from_millis(300),
        prompt_turn: None,
        ..TimeoutBudget::default()
    };

    // Case A: Orphaned `Running` session with a wedged live peer ignoring `session/cancel`.
    {
        let (engine, mut rx, _op_started) = make_chaos_engine(
            vec![ChaosBehavior::HangOnPromptTurn {
                ignore_cancel: true,
            }],
            true,
            timeouts.clone(),
        )
        .await;
        let sid = "sess-orphan-running-live";
        create_session(&engine, sid).await;
        // Establish a live peer via ensure_connected, then inject an orphaned `Running` state
        // with a failed tool_call and NO active cancel waiter.
        let turn_gen = {
            let map = engine.inner.sessions.lock().await;
            map.get(sid).unwrap().active_turn_gen
        };
        let _ = engine
            .ensure_connected(sid, super::super::connection::ConnectOwner::Turn(turn_gen))
            .await
            .expect("connect live peer");
        {
            let mut map = engine.inner.sessions.lock().await;
            let sess = map.get_mut(sid).unwrap();
            sess.state.header.status = SessionStatus::Running;
            sess.state.header.activity_state = AgentActivityState::Working;
            sess.active_turn_cancel = None;
            sess.active_compaction_cancel = None;
            sess.state.entries.push(TranscriptEntry::ToolCall {
                id: "tc-orphan-1".to_string(),
                timestamp: now_rfc3339(),
                tool_call_id: "call-orphan-1".to_string(),
                title: "run_command".to_string(),
                kind: Some("execute".to_string()),
                status: ToolCallStatus::Failed,
                locations: Vec::new(),
                content: Vec::new(),
                raw_input: None,
                raw_output: None,
                agent_id: Some("agy".to_string()),
                branch_id: None,
                detached: false,
                detached_at_epoch: None,
            });
        }

        engine
            .handle_envelope(Envelope::new(
                "cancel-orphan-live",
                "prompt.cancel",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let ack = wait_for_correlation(&mut rx, "cancel-orphan-live", "orphan_live_cancel").await;
        assert_eq!(ack.message_type, "ack");

        assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "orphan_running_live")
            .await;
    }

    // Case B: Orphaned `Running` session with NO live peer at all settles immediately on Cancel.
    {
        let (engine, mut rx, _op_started) = make_chaos_engine(vec![], true, timeouts).await;
        let sid = "sess-orphan-running-offline";
        create_session(&engine, sid).await;
        {
            let mut map = engine.inner.sessions.lock().await;
            let sess = map.get_mut(sid).unwrap();
            sess.state.header.status = SessionStatus::Running;
            sess.state.header.activity_state = AgentActivityState::Thinking;
            sess.active_turn_cancel = None;
            sess.active_compaction_cancel = None;
        }

        engine
            .handle_envelope(Envelope::new(
                "cancel-orphan-offline",
                "prompt.cancel",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let ack =
            wait_for_correlation(&mut rx, "cancel-orphan-offline", "orphan_offline_cancel").await;
        assert_eq!(ack.message_type, "ack");

        assert_session_recovers_and_accepts_followup(
            &engine,
            &mut rx,
            sid,
            "orphan_running_offline",
        )
        .await;
    }
}

/// Verifies abrupt peer EOF during `ensure_connected` (`session/new`, while `sess.live` is still
/// `None`) settles out of `SessionStatus::Connecting` instead of deadlocking forever.
#[tokio::test]
async fn chaos_peer_eof_during_session_setup_never_wedges_connecting() {
    let timeouts = TimeoutBudget {
        session_setup: Duration::from_secs(30),
        compaction: Duration::from_secs(30),
        cancel_grace: Duration::from_secs(5),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(30)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, _started) =
        make_chaos_engine(vec![ChaosBehavior::DropPeerDuringSetup], true, timeouts).await;
    let sid = "sess-eof-during-setup";
    create_session(&engine, sid).await;

    engine
        .handle_envelope(Envelope::new(
            "send-eof-setup",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "connect and drop" }),
        ))
        .await;

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "eof_during_setup").await;
}

/// Verifies a delayed stale `PeerEvent::Closed` from a detached Peer #1 never wipes
/// `steer_buffer` or clobbers Peer #2 after `force_interrupt` steer breaks out of hung compaction.
#[tokio::test]
async fn chaos_delayed_stale_peer_close_never_clobbers_reconnect_or_steer_buffer() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(30),
        session_setup: Duration::from_secs(30),
        cancel_grace: Duration::from_millis(50),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(30)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, op_started) = make_chaos_engine(
        vec![ChaosBehavior::HangOnCompactWithDelayedStaleEof],
        true,
        timeouts,
    )
    .await;
    let sid = "sess-stale-eof-guard";
    create_session(&engine, sid).await;

    let notified = op_started.notified();
    engine
        .handle_envelope(Envelope::new(
            "cmp-stale-eof",
            "session.compact",
            now_rfc3339(),
            json!({ "sessionId": sid }),
        ))
        .await;
    tokio::time::timeout(Duration::from_secs(1), notified)
        .await
        .expect("compaction reached upstream");

    engine
        .handle_envelope(Envelope::new(
            "steer-stale-eof",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": sid,
                "prompt": "must survive delayed Peer 1 EOF",
                "dispatchMode": "steer",
                "forceInterrupt": true
            }),
        ))
        .await;
    let ack = wait_for_correlation(&mut rx, "steer-stale-eof", "steer_stale_eof").await;
    assert_eq!(ack.message_type, "ack");

    // Wait past Peer #1's delayed EOF and verify Peer #2 completed the steered turn cleanly.
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                !sess.compacting
                    && sess.state.header.status == SessionStatus::Idle
                    && sess.state.entries.iter().any(|e| match e {
                        TranscriptEntry::AssistantMessage {
                            text, is_streaming, ..
                        } => !*is_streaming && text.contains("must survive delayed Peer 1 EOF"),
                        _ => false,
                    })
            };
            if done {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("steered prompt must complete on Peer #2 despite delayed Peer #1 EOF");

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_stale_eof_guard")
        .await;
}

/// Verifies `session.compact` triggered while `Running` (no foreground tools -> `ScheduledCancelNow`)
/// on an unresponsive peer AND during a Reactive Wakeup never hangs or leaks `pending_compaction`.
#[tokio::test]
async fn chaos_mid_turn_and_reactive_wakeup_compaction_never_hangs_or_leaks() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(10),
        session_setup: Duration::from_millis(300),
        cancel_grace: Duration::from_millis(60),
        control_rpc: Duration::from_millis(300),
        prompt_turn: None,
        background_yield_debounce: Duration::from_millis(15),
        ..TimeoutBudget::default()
    };

    // Case A: `session.compact` during active `Running` turn with unresponsive peer (`ScheduledCancelNow`).
    {
        let (engine, mut rx, op_started) = make_chaos_engine(
            vec![ChaosBehavior::HangOnPromptTurnNoTools {
                ignore_cancel: true,
            }],
            true,
            timeouts.clone(),
        )
        .await;
        let sid = "sess-compact-while-running-hung";
        create_session(&engine, sid).await;

        let notified = op_started.notified();
        engine
            .handle_envelope(Envelope::new(
                "send-run-1",
                "prompt.send",
                now_rfc3339(),
                json!({ "sessionId": sid, "prompt": "run without tools" }),
            ))
            .await;
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .expect("turn reached upstream");

        engine
            .handle_envelope(Envelope::new(
                "compact-mid-run",
                "session.compact",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let ack = wait_for_correlation(&mut rx, "compact-mid-run", "compact_mid_run").await;
        assert_eq!(ack.message_type, "ack");
        assert_eq!(ack.payload["detail"], json!("compaction_scheduled"));

        // Must cancel wedged turn within `cancel_grace`, execute compaction on Peer #2, and settle.
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let compacted = {
                    let map = engine.inner.sessions.lock().await;
                    let sess = map.get(sid).unwrap();
                    !sess.compacting
                        && sess.pending_compaction.is_none()
                        && sess.state.header.status == SessionStatus::Idle
                        && sess.state.entries.iter().any(|e| {
                            matches!(
                                e,
                                TranscriptEntry::Compaction {
                                    status: CompactionStatus::Completed,
                                    ..
                                }
                            )
                        })
                };
                if compacted {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect(
            "mid-turn ScheduledCancelNow compaction must break out of wedged turn and complete",
        );

        assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "mid_turn_compact")
            .await;
    }

    // Case B: `session.compact` during Reactive Wakeup (`DetachedWaitOutcome::ForceCancelled`)
    // must consume `pending_compaction`, run compaction, and leave `pending_compaction == None`.
    {
        let (engine, mut rx, op_started) = make_chaos_engine(
            vec![ChaosBehavior::ReactiveDaemonWakeupWithFailedToolHang {
                ignore_cancel: true,
            }],
            true,
            timeouts,
        )
        .await;
        let sid = "sess-compact-reactive-wakeup";
        create_session(&engine, sid).await;

        let notified = op_started.notified();
        engine
            .handle_envelope(Envelope::new(
                "send-rw-compact",
                "prompt.send",
                now_rfc3339(),
                json!({ "sessionId": sid, "prompt": "start daemon" }),
            ))
            .await;
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .expect("reactive wakeup reached failed tool state");

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let ready = {
                    let map = engine.inner.sessions.lock().await;
                    let sess = map.get(sid).unwrap();
                    sess.detached_bg_wait_gen.is_some()
                        && sess.state.header.status == SessionStatus::Running
                };
                if ready {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("detached reactive wakeup running");

        engine
            .handle_envelope(Envelope::new(
                "compact-rw",
                "session.compact",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let ack = wait_for_correlation(&mut rx, "compact-rw", "compact_reactive_wakeup").await;
        assert_eq!(ack.message_type, "ack");

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let compacted = {
                    let map = engine.inner.sessions.lock().await;
                    let sess = map.get(sid).unwrap();
                    !sess.compacting
                        && sess.pending_compaction.is_none()
                        && sess.state.header.status == SessionStatus::Idle
                        && sess.state.entries.iter().any(|e| {
                            matches!(
                                e,
                                TranscriptEntry::Compaction {
                                    status: CompactionStatus::Completed,
                                    ..
                                }
                            )
                        })
                };
                if compacted {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("reactive wakeup compaction must not leak pending_compaction");

        assert_session_recovers_and_accepts_followup(
            &engine,
            &mut rx,
            sid,
            "reactive_wakeup_compact",
        )
        .await;
    }
}

/// Verifies cancelling mid-Tier-2 `session/load` resets `replaying_load = false` so subsequent
/// turns on a fresh connection do NOT silently drop assistant text chunks.
#[tokio::test]
async fn chaos_cancel_mid_session_load_never_blackholes_future_chunks() {
    let timeouts = TimeoutBudget {
        session_setup: Duration::from_secs(30),
        compaction: Duration::from_secs(10),
        cancel_grace: Duration::from_millis(60),
        control_rpc: Duration::from_millis(300),
        prompt_turn: Some(Duration::from_secs(10)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, op_started) =
        make_chaos_engine(vec![ChaosBehavior::HangOnSessionLoad], true, timeouts).await;
    let sid = "sess-cancel-mid-load";
    create_session(&engine, sid).await;
    // Seed an existing provider affinity so `ensure_connected` enters Tier-2 `session/load`.
    {
        let mut map = engine.inner.sessions.lock().await;
        let sess = map.get_mut(sid).unwrap();
        sess.provider_affinities.insert(
            "agy".to_string(),
            ProviderAffinityRecord {
                acp_session_id: "prior-acp-sid".to_string(),
                synced_entry_count: 1,
                branch_id: None,
                mainline_epoch: 0,
                synced_up_to_entry_id: None,
                invalidated: false,
            },
        );
    }

    let notified = op_started.notified();
    engine
        .handle_envelope(Envelope::new(
            "send-load-hang",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "resume via load" }),
        ))
        .await;
    tokio::time::timeout(Duration::from_secs(1), notified)
        .await
        .expect("session/load reached upstream");

    engine
        .handle_envelope(Envelope::new(
            "cancel-load-hang",
            "prompt.cancel",
            now_rfc3339(),
            json!({ "sessionId": sid }),
        ))
        .await;
    let ack = wait_for_correlation(&mut rx, "cancel-load-hang", "cancel_mid_load").await;
    assert_eq!(ack.message_type, "ack");

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "cancel_mid_load").await;
    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get(sid).unwrap();
        assert!(
            !sess.replaying_load,
            "replaying_load must be cleared after cancel mid-session/load"
        );
    }
}

/// Verifies cold-connect `apply_initial_session_preferences` bounds hanging `session/set_config_option`
/// by `TimeoutBudget::control_rpc` so the initial turn proceeds instead of hanging forever.
#[tokio::test]
async fn chaos_initial_preference_rpc_hang_recovers_within_control_rpc_budget() {
    let timeouts = TimeoutBudget {
        session_setup: Duration::from_secs(5),
        compaction: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(80),
        control_rpc: Duration::from_millis(60),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, op_started) = make_chaos_engine(
        vec![ChaosBehavior::HangOnInitialConfigOption],
        true,
        timeouts,
    )
    .await;
    let sid = "sess-initial-pref-hang";
    engine
        .handle_envelope(Envelope::new(
            "create-pref-hang",
            "session.create",
            now_rfc3339(),
            json!({
                "sessionId": sid,
                "agentId": "agy",
                "workspacePath": "/tmp/chaos-ws",
                "modelId": "m2"
            }),
        ))
        .await;

    let notified = op_started.notified();
    engine
        .handle_envelope(Envelope::new(
            "send-pref-hang",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "proceed after preference timeout" }),
        ))
        .await;
    tokio::time::timeout(Duration::from_secs(1), notified)
        .await
        .expect("initial set_config_option reached upstream");

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                sess.state.header.status == SessionStatus::Idle
                    && sess.state.entries.iter().any(|e| match e {
                        TranscriptEntry::AssistantMessage {
                            text, is_streaming, ..
                        } => !*is_streaming && text.contains("proceed after preference timeout"),
                        _ => false,
                    })
            };
            if done {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("turn must not hang when initial set_config_option never replies");

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "initial_pref_hang").await;
}

/// Regression: `orchestration.send_to_session` MUST reserve turn status before invoking
/// `run_prompt_turn` so prompts dispatched to new or idle sessions execute instead of silently
/// returning empty `assistantText`.
#[tokio::test]
async fn regression_send_to_session_dispatches_on_idle_and_new_session() {
    let timeouts = TimeoutBudget {
        session_setup: Duration::from_secs(5),
        compaction: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(80),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, _started) = make_chaos_engine(vec![], true, timeouts).await;

    // 1. Newly spawned delegated session (`sessionId` omitted, `waitForTurn: true`).
    engine
        .handle_envelope(Envelope::new(
            "deleg-new-1",
            "orchestration.send_to_session",
            now_rfc3339(),
            json!({
                "prompt": "hello delegated new session",
                "agentId": "agy",
                "workspacePath": "/tmp/chaos-ws",
                "waitForTurn": true
            }),
        ))
        .await;
    let res1 = wait_for_correlation(&mut rx, "deleg-new-1", "send_to_session_new").await;
    assert_eq!(res1.message_type, "orchestration.send_to_session.result");
    assert_eq!(res1.payload["ok"], json!(true));
    assert!(
        res1.payload["assistantText"]
            .as_str()
            .unwrap_or_default()
            .contains("hello delegated new session"),
        "delegated new session must actually dispatch prompt and return assistantText, got {:?}",
        res1.payload
    );

    // 2. Existing idle session (`waitForTurn: true`).
    let existing_sid = res1.payload["sessionId"].as_str().unwrap().to_string();
    engine
        .handle_envelope(Envelope::new(
            "deleg-idle-2",
            "orchestration.send_to_session",
            now_rfc3339(),
            json!({
                "sessionId": existing_sid,
                "prompt": "hello existing idle session",
                "waitForTurn": true
            }),
        ))
        .await;
    let res2 = wait_for_correlation(&mut rx, "deleg-idle-2", "send_to_session_idle").await;
    assert_eq!(res2.message_type, "orchestration.send_to_session.result");
    assert!(
        res2.payload["assistantText"]
            .as_str()
            .unwrap_or_default()
            .contains("hello existing idle session"),
        "existing idle session must dispatch prompt, got {:?}",
        res2.payload
    );
}

/// Regression: if an upstream `/compact` fallback emits `session/request_permission` (moving
/// the session to `NeedsPermission`) and then times out OR is interrupted by `force_interrupt`
/// steer, compaction teardown MUST cancel pending approvals, reset `NeedsPermission` -> `Idle`,
/// and accept follow-up turns without wedging.
#[tokio::test]
async fn regression_compaction_needs_permission_timeout_and_force_steer_unlocks() {
    // Case A: Compaction timeout while in `NeedsPermission`.
    {
        let timeouts = TimeoutBudget {
            compaction: Duration::from_millis(80),
            session_setup: Duration::from_secs(5),
            cancel_grace: Duration::from_millis(60),
            control_rpc: Duration::from_secs(5),
            prompt_turn: Some(Duration::from_secs(5)),
            ..TimeoutBudget::default()
        };
        let (engine, mut rx, op_started) = make_chaos_engine(
            vec![ChaosBehavior::SlashCompactRequestsPermissionThenHangs],
            false,
            timeouts,
        )
        .await;
        let sid = "sess-compact-perm-timeout";
        create_session(&engine, sid).await;

        let notified = op_started.notified();
        engine
            .handle_envelope(Envelope::new(
                "cmp-perm-to",
                "session.compact",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .expect("permission request emitted during /compact");

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let done = {
                    let map = engine.inner.sessions.lock().await;
                    let sess = map.get(sid).unwrap();
                    !sess.compacting && sess.state.header.status == SessionStatus::Idle
                };
                if done {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("compaction timeout must clear NeedsPermission back to Idle");

        {
            let map = engine.inner.sessions.lock().await;
            let sess = map.get(sid).unwrap();
            assert!(!sess.state.header.has_pending_permission);
        }
        assert!(engine.inner.approvals.lock().await.is_empty());
        assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "compact_perm_timeout")
            .await;
    }

    // Case B: `force_interrupt` steer while `/compact` is in `NeedsPermission`.
    {
        let timeouts = TimeoutBudget {
            compaction: Duration::from_secs(30),
            session_setup: Duration::from_secs(5),
            cancel_grace: Duration::from_millis(60),
            control_rpc: Duration::from_secs(5),
            prompt_turn: Some(Duration::from_secs(5)),
            ..TimeoutBudget::default()
        };
        let (engine, mut rx, op_started) = make_chaos_engine(
            vec![ChaosBehavior::SlashCompactRequestsPermissionThenHangs],
            false,
            timeouts,
        )
        .await;
        let sid = "sess-compact-perm-steer";
        create_session(&engine, sid).await;

        let notified = op_started.notified();
        engine
            .handle_envelope(Envelope::new(
                "cmp-perm-steer",
                "session.compact",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .expect("permission request emitted during /compact");

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let in_perm = {
                    let map = engine.inner.sessions.lock().await;
                    map.get(sid).unwrap().state.header.status == SessionStatus::NeedsPermission
                };
                if in_perm {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("session reached NeedsPermission during /compact");

        engine
            .handle_envelope(Envelope::new(
                "steer-break-perm",
                "prompt.send",
                now_rfc3339(),
                json!({
                    "sessionId": sid,
                    "prompt": "steer out of compact permission",
                    "dispatchMode": "steer",
                    "forceInterrupt": true
                }),
            ))
            .await;
        let ack = wait_for_correlation(&mut rx, "steer-break-perm", "steer_break_perm").await;
        assert_eq!(ack.message_type, "ack");

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let done = {
                    let map = engine.inner.sessions.lock().await;
                    let sess = map.get(sid).unwrap();
                    !sess.compacting
                        && sess.state.header.status == SessionStatus::Idle
                        && sess.state.entries.iter().any(|e| match e {
                            TranscriptEntry::AssistantMessage {
                                text, is_streaming, ..
                            } => !*is_streaming && text.contains("steer out of compact permission"),
                            _ => false,
                        })
                };
                if done {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("force_interrupt steer must clear NeedsPermission and execute steered prompt");

        assert!(engine.inner.approvals.lock().await.is_empty());
        assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "compact_perm_steer")
            .await;
    }
}

/// Regression: double `prompt.cancel` and `prompt.cancel` + `session.disconnect(evict: false)`
/// during `cancel_grace` MUST bump `active_turn_gen` so a late-waking Turn 1 can never kill
/// Turn 2's live connection or overwrite a cleanly disconnected `Idle` session with `Error`.
#[tokio::test]
async fn regression_double_cancel_and_disconnect_never_clobbers_turn2_or_idle() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(10),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(60),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(10)),
        ..TimeoutBudget::default()
    };

    // Case A: `prompt.cancel` followed immediately by `session.disconnect(evict: false)` must
    // leave the session cleanly `Idle` (never overwritten with `Error` by Turn 1's transport wake).
    {
        let (engine, mut rx, op_started) = make_chaos_engine(
            vec![ChaosBehavior::HangOnPromptTurn {
                ignore_cancel: true,
            }],
            true,
            timeouts.clone(),
        )
        .await;
        let sid = "sess-cancel-then-disconnect";
        create_session(&engine, sid).await;

        let notified = op_started.notified();
        engine
            .handle_envelope(Envelope::new(
                "t1-send",
                "prompt.send",
                now_rfc3339(),
                json!({ "sessionId": sid, "prompt": "hung turn 1" }),
            ))
            .await;
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .expect("turn 1 reached upstream");

        engine
            .handle_envelope(Envelope::new(
                "t1-cancel",
                "prompt.cancel",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        engine
            .handle_envelope(Envelope::new(
                "t1-disc",
                "session.disconnect",
                now_rfc3339(),
                json!({ "sessionId": sid, "evict": false }),
            ))
            .await;
        let _ = wait_for_correlation(&mut rx, "t1-disc", "disconnect_after_cancel").await;

        tokio::time::sleep(Duration::from_millis(120)).await;
        {
            let map = engine.inner.sessions.lock().await;
            let sess = map.get(sid).unwrap();
            assert_eq!(
                sess.state.header.status,
                SessionStatus::Idle,
                "stale Turn 1 transport error must not overwrite disconnected Idle status"
            );
        }
        assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "cancel_disconnect")
            .await;
    }

    // Case B: Double `prompt.cancel` followed immediately by Turn 2 after settlement must never
    // allow Turn 1's stale `cancel_grace` wake to detach Turn 2's live connection or cancel Turn 2.
    {
        let (engine, mut rx, op_started) = make_chaos_engine(
            vec![ChaosBehavior::HangOnPromptTurn {
                ignore_cancel: true,
            }],
            true,
            timeouts,
        )
        .await;
        let sid = "sess-double-cancel-turn2";
        create_session(&engine, sid).await;

        let notified = op_started.notified();
        engine
            .handle_envelope(Envelope::new(
                "dc-send-1",
                "prompt.send",
                now_rfc3339(),
                json!({ "sessionId": sid, "prompt": "hung turn 1" }),
            ))
            .await;
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .expect("turn 1 reached upstream");

        for idx in 1..=2 {
            engine
                .handle_envelope(Envelope::new(
                    format!("dc-cancel-{idx}"),
                    "prompt.cancel",
                    now_rfc3339(),
                    json!({ "sessionId": sid }),
                ))
                .await;
        }
        assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "double_cancel_turn2")
            .await;
    }
}

/// Regression: `session.mainline.reset` detaches `active_conn_id` via `detach_live()` so closing
/// the old peer's transport never triggers a stale `PeerEvent::Closed` that aborts a follow-up
/// `prompt.send`.
#[tokio::test]
async fn regression_mainline_reset_detaches_conn_id_before_followup_prompt() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(80),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, _started) = make_chaos_engine(vec![], true, timeouts).await;
    let sid = "sess-mainline-reset-conn";
    create_session(&engine, sid).await;

    for idx in 1..=2 {
        let corr = format!("mr-turn-{idx}");
        engine
            .handle_envelope(Envelope::new(
                corr.clone(),
                "prompt.send",
                now_rfc3339(),
                json!({ "sessionId": sid, "prompt": format!("turn {idx}") }),
            ))
            .await;
        let ack = wait_for_correlation(&mut rx, &corr, "mr_turn").await;
        assert_eq!(ack.message_type, "ack");
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let done = {
                    let map = engine.inner.sessions.lock().await;
                    let sess = map.get(sid).unwrap();
                    sess.state.header.status == SessionStatus::Idle
                        && sess.state.entries.iter().any(|e| match e {
                            TranscriptEntry::AssistantMessage {
                                text, is_streaming, ..
                            } => !*is_streaming && text.contains(&format!("turn {idx}")),
                            _ => false,
                        })
                };
                if done {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("turn completed");
    }

    let anchor_entry_id = {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get(sid).unwrap();
        assert!(sess.active_conn_id.is_some());
        crate::reducer::entry_id_of(&sess.state.entries[1]).to_string()
    };

    engine
        .handle_envelope(Envelope::new(
            "mr-reset",
            "session.mainline.reset",
            now_rfc3339(),
            json!({ "sessionId": sid, "anchorEntryId": anchor_entry_id }),
        ))
        .await;
    let reset_res = wait_for_correlation(&mut rx, "mr-reset", "mainline_reset").await;
    assert_eq!(reset_res.message_type, "session.mainline.reset.result");

    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get(sid).unwrap();
        assert!(
            sess.active_conn_id.is_none(),
            "mainline.reset must clear active_conn_id via detach_live()"
        );
    }

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_mainline_reset")
        .await;
}

/// Regression: stale `PeerEvent::IncomingRequest` arriving concurrently with peer close/disconnect
/// MUST NOT flip a settled session back into `NeedsPermission`, and `approval.decide` failing on
/// a closed responder MUST still clear `NeedsPermission` so the session never deadlocks.
#[tokio::test]
async fn regression_stale_permission_and_failed_approval_decide_never_lock_needs_permission() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(80),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, _started) = make_chaos_engine(vec![], true, timeouts).await;
    let sid = "sess-stale-perm-guard";
    create_session(&engine, sid).await;

    async fn make_real_responder(
        close_peer_immediately: bool,
    ) -> crate::transport::RequestResponder {
        let (client_read, mut server_write) = tokio::io::duplex(4096);
        let (server_read, client_write) = tokio::io::duplex(4096);
        let (peer, mut events) = crate::transport::JsonRpcPeer::spawn(client_read, client_write);
        let req = json!({
            "jsonrpc": "2.0",
            "id": 77,
            "method": "session/request_permission",
            "params": {}
        });
        server_write
            .write_all(format!("{req}\n").as_bytes())
            .await
            .unwrap();
        let responder = loop {
            if let Some(crate::transport::PeerEvent::IncomingRequest(inc)) = events.recv().await {
                break inc.responder;
            }
        };
        if close_peer_immediately {
            // Break the outbound pipe so the writer task exits on BrokenPipe and drops
            // `outgoing_rx`, guaranteeing `responder.reply_result(...)` returns a transport error.
            drop(server_read);
            let _ = peer.send_notification("noop", None).await;
            while let Some(ev) = events.recv().await {
                if matches!(ev, crate::transport::PeerEvent::ProtocolError(_)) {
                    break;
                }
            }
            for _ in 0..50 {
                if peer.send_notification("noop", None).await.is_err() {
                    break;
                }
                tokio::task::yield_now().await;
            }
            peer.close().await;
            drop(server_write);
        } else {
            // Keep peer alive in background until responder is dropped.
            tokio::spawn(async move {
                let _keep = (peer, server_write, server_read, events);
                tokio::time::sleep(Duration::from_millis(200)).await;
            });
        }
        responder
    }

    // 1. Stale `conn_id` passed to `register_and_emit_approval` after disconnect must be ignored.
    let stale_responder = make_real_responder(false).await;
    let event1 = ApprovalRequestedEvent {
        approval_id: "apr-stale-1".to_string(),
        node_id: Some("chaos-node".to_string()),
        session_id: sid.to_string(),
        branch_id: None,
        kind: ApprovalKind::Permission,
        received_at: now_rfc3339(),
        expires_at: None,
        permission: None,
        question: None,
    };
    engine
        .register_and_emit_approval(
            sid,
            Some(999),
            "apr-stale-1".to_string(),
            event1,
            stale_responder,
            crate::runtime::ApprovalResponderKind::Permission,
        )
        .await;
    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get(sid).unwrap();
        assert_eq!(sess.state.header.status, SessionStatus::Idle);
        assert!(!sess.state.header.has_pending_permission);
    }
    assert!(engine.inner.approvals.lock().await.is_empty());

    // 2. Active approval whose responder channel is already closed: `approval.decide` returns
    // `approval_reply_failed` AND must clear `NeedsPermission` back to `Idle`.
    let dead_responder = make_real_responder(true).await;
    let event2 = ApprovalRequestedEvent {
        approval_id: "apr-dead-2".to_string(),
        node_id: Some("chaos-node".to_string()),
        session_id: sid.to_string(),
        branch_id: None,
        kind: ApprovalKind::Permission,
        received_at: now_rfc3339(),
        expires_at: None,
        permission: None,
        question: None,
    };
    engine
        .register_and_emit_approval(
            sid,
            None,
            "apr-dead-2".to_string(),
            event2,
            dead_responder,
            crate::runtime::ApprovalResponderKind::Permission,
        )
        .await;
    {
        let map = engine.inner.sessions.lock().await;
        assert_eq!(
            map.get(sid).unwrap().state.header.status,
            SessionStatus::NeedsPermission
        );
    }

    engine
        .handle_envelope(Envelope::new(
            "decide-dead-2",
            "approval.decide",
            now_rfc3339(),
            json!({
                "approvalId": "apr-dead-2",
                "sessionId": sid,
                "outcome": { "kind": "permission_cancelled" }
            }),
        ))
        .await;
    let err_env = wait_for_correlation(&mut rx, "decide-dead-2", "approval_decide_dead").await;
    assert_eq!(err_env.message_type, "error");
    assert_eq!(err_env.payload["code"], json!("approval_reply_failed"));

    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get(sid).unwrap();
        assert_eq!(
            sess.state.header.status,
            SessionStatus::Idle,
            "failed approval.decide on dead transport must clear NeedsPermission"
        );
        assert!(!sess.state.header.has_pending_permission);
    }
    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_dead_approval").await;
}

/// Regression: `try_reserve_turn_status` bumps `active_turn_gen` immediately on reservation and
/// normal turn settlement also bumps `active_turn_gen`, so a stale cancel watchdog from Turn 1
/// can never detach Turn 2's live peer or cancel Turn 2 while Turn 2 is starting.
#[tokio::test]
async fn regression_turn_reservation_gen_guards_stale_cancel_watchdog_against_turn2() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(80),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, _started) = make_chaos_engine(vec![], true, timeouts).await;
    let sid = "sess-gen-watchdog-turn2";
    create_session(&engine, sid).await;

    // Run Turn 1 cleanly and capture the generation Turn 1 had before settlement.
    engine
        .handle_envelope(Envelope::new(
            "t1-ok",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "turn one" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "t1-ok", "turn1_ok").await;
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let idle = {
                let map = engine.inner.sessions.lock().await;
                map.get(sid).unwrap().state.header.status == SessionStatus::Idle
            };
            if idle {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("turn 1 settled");

    let post_t1_gen = {
        let map = engine.inner.sessions.lock().await;
        map.get(sid).unwrap().active_turn_gen
    };
    assert!(
        post_t1_gen >= 2,
        "Turn 1 reservation + settlement must advance active_turn_gen (>= 2), got {post_t1_gen}"
    );

    // Simulate Turn 2 reservation (before Step 1 runs) and fire a stale watchdog with `post_t1_gen`
    // AND with `post_t1_gen - 1`; neither may detach Turn 2's live connection or cancel Turn 2.
    {
        let mut map = engine.inner.sessions.lock().await;
        let sess = map.get_mut(sid).unwrap();
        assert!(sess.live.is_some());
        sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
        sess.state.header.status = SessionStatus::Running;
    }
    engine
        .force_settle_cancelled_if_unchanged(sid, post_t1_gen - 1, 0)
        .await;
    engine
        .force_settle_cancelled_if_unchanged(sid, post_t1_gen, 0)
        .await;
    {
        let mut map = engine.inner.sessions.lock().await;
        let sess = map.get_mut(sid).unwrap();
        assert_eq!(sess.state.header.status, SessionStatus::Running);
        assert!(sess.live.is_some());
        // Clean up simulated reservation before follow-up invariant check.
        sess.state.header.status = SessionStatus::Idle;
    }

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_gen_watchdog").await;
}

/// Regression: starting `session.compact` on an `Idle` session with an active detached daemon
/// waiter must immediately supersede the detached waiter so its late `end_turn` cannot clobber
/// the active compaction entry/status or silently drop prompts queued during compaction.
#[tokio::test]
async fn regression_compaction_during_detached_daemon_waiter_never_clobbers_or_drops_queued_prompt()
{
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(80),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, op_started) = make_chaos_engine(
        vec![ChaosBehavior::DaemonYieldThenResolveDuringCompact],
        true,
        timeouts,
    )
    .await;
    let sid = "sess-detached-vs-compact";
    create_session(&engine, sid).await;

    // 1. Launch daemon prompt and wait for clean foreground yield back to `Idle` with detached waiter.
    engine
        .handle_envelope(Envelope::new(
            "d-t1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "start daemon" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "d-t1", "daemon_t1_ack").await;
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let yielded = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                sess.state.header.status == SessionStatus::Idle
                    && sess.detached_bg_wait_gen.is_some()
            };
            if yielded {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("daemon turn must yield to Idle with detached_bg_wait_gen active");

    // 2. Invoke `session.compact` while `Idle` and queue a follow-up prompt while compaction runs.
    let compact_started = op_started.notified();
    engine
        .handle_envelope(Envelope::new(
            "d-compact",
            "session.compact",
            now_rfc3339(),
            json!({ "sessionId": sid }),
        ))
        .await;
    let ack = wait_for_correlation(&mut rx, "d-compact", "compact_ack").await;
    assert_eq!(ack.message_type, "ack");
    tokio::time::timeout(Duration::from_secs(1), compact_started)
        .await
        .expect("compaction RPC should start");

    // Queue a prompt while compaction is in flight (and while stale detached `end_turn` arrives).
    engine
        .handle_envelope(Envelope::new(
            "d-queued",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "queued-during-compact" }),
        ))
        .await;
    let q_ack = wait_for_correlation(&mut rx, "d-queued", "queued_ack").await;
    assert_eq!(q_ack.message_type, "ack");

    // 3. Wait until compaction AND the queued prompt both complete cleanly.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                let compact_ok = sess.state.entries.iter().any(|e| {
                    matches!(
                        e,
                        TranscriptEntry::Compaction {
                            status: CompactionStatus::Completed,
                            summary: Some(s),
                            ..
                        } if s.contains("Compact finished after detached daemon")
                    )
                });
                let queued_reply_ok = sess.state.entries.iter().any(|e| {
                    matches!(
                        e,
                        TranscriptEntry::AssistantMessage { text, is_streaming: false, .. }
                            if text.contains("queued-during-compact")
                    )
                });
                compact_ok
                    && queued_reply_ok
                    && !sess.compacting
                    && sess.state.header.status == SessionStatus::Idle
                    && sess.detached_bg_wait_gen.is_none()
                    && sess.queued_prompts.is_empty()
            };
            if done {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("compaction summary and queued follow-up prompt must both complete without clobbering");

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_detached_compact")
        .await;
}

/// Regression: a Tier-2 `force_interrupt` steer sent to an orphaned `Running` session without
/// an active `turn_cancel` waiter must arm the bounded `cancel_grace` watchdog, force-settle the
/// wedged state, and automatically execute the steered prompt.
#[tokio::test]
async fn regression_tier2_force_steer_recovers_orphaned_running_session_and_runs_steered_prompt() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(60),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, _started) = make_chaos_engine(vec![], true, timeouts).await;
    let sid = "sess-orphan-force-steer";
    create_session(&engine, sid).await;

    // Wedge session into orphaned `Running` state with `active_turn_cancel == None`.
    {
        let mut map = engine.inner.sessions.lock().await;
        let sess = map.get_mut(sid).unwrap();
        sess.state.header.status = SessionStatus::Running;
        sess.state.header.activity_state = AgentActivityState::Working;
        sess.active_turn_cancel = None;
    }

    // Send Tier-2 `force_interrupt: true` steer.
    engine
        .handle_envelope(Envelope::new(
            "orphan-steer-1",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": sid,
                "prompt": "urgent-steer-prompt",
                "dispatchMode": "steer",
                "forceInterrupt": true
            }),
        ))
        .await;
    let ack = wait_for_correlation(&mut rx, "orphan-steer-1", "orphan_steer_ack").await;
    assert_eq!(ack.message_type, "ack");

    // Within bounded `cancel_grace`, watchdog must recover the wedged session AND execute the
    // steered prompt end-to-end.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                let steer_replied = sess.state.entries.iter().any(|e| {
                    matches!(
                        e,
                        TranscriptEntry::AssistantMessage { text, is_streaming: false, .. }
                            if text.contains("urgent-steer-prompt")
                    )
                });
                steer_replied
                    && sess.state.header.status == SessionStatus::Idle
                    && sess.steer_buffer.is_empty()
                    && sess.steer_phase == SteerPhase::Idle
            };
            if done {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("force_interrupt steer must recover orphaned Running session and run steered prompt");

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_orphan_steer").await;
}

/// Regression: `prompt.cancel` during a hung Step 2.5 per-turn `configOverrides` RPC must break
/// out immediately within bounded time (far below `control_rpc` budget) and recover cleanly.
#[tokio::test]
async fn regression_cancel_interrupts_hung_per_turn_config_override_immediately() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(60),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, op_started) = make_chaos_engine(
        vec![ChaosBehavior::HangOnPerTurnConfigOverride],
        true,
        timeouts,
    )
    .await;
    let sid = "sess-cancel-step25-cfg";
    create_session(&engine, sid).await;

    // Warm up connection on Turn 1.
    engine
        .handle_envelope(Envelope::new(
            "cfg-t1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "warm up" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "cfg-t1", "warm_up_ack").await;
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let idle = {
                let map = engine.inner.sessions.lock().await;
                map.get(sid).unwrap().state.header.status == SessionStatus::Idle
            };
            if idle {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("warm up settled");

    // Turn 2 hangs in Step 2.5 applying `configOverrides: { "model": "m2" }`.
    let started = op_started.notified();
    engine
        .handle_envelope(Envelope::new(
            "cfg-t2",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": sid,
                "prompt": "override turn",
                "configOverrides": { "model": "m2" }
            }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "cfg-t2", "cfg_t2_ack").await;
    tokio::time::timeout(Duration::from_secs(1), started)
        .await
        .expect("Step 2.5 set_config_option RPC should start");

    // Cancel must break Step 2.5 well below the 5s `control_rpc` budget.
    let cancel_t0 = std::time::Instant::now();
    engine
        .handle_envelope(Envelope::new(
            "cfg-cancel",
            "prompt.cancel",
            now_rfc3339(),
            json!({ "sessionId": sid }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "cfg-cancel", "cfg_cancel_ack").await;
    tokio::time::timeout(Duration::from_millis(600), async {
        loop {
            let settled = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                sess.state.header.status == SessionStatus::Idle && sess.live.is_none()
            };
            if settled {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("cancel must interrupt Step 2.5 config override far below 5s control_rpc timeout");
    assert!(
        cancel_t0.elapsed() < Duration::from_secs(1),
        "Step 2.5 cancel took {:?}",
        cancel_t0.elapsed()
    );

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_step25_cancel").await;
}

/// Regression: `PeerEvent::Closed` while in `NeedsPermission` (`has_pending_permission == true`)
/// must clear `has_pending_permission` and `has_pending_question` inside the `sessions` lock even
/// if `self.inner.approvals` was already drained concurrently.
#[tokio::test]
async fn regression_peer_closed_clears_pending_permission_flags_even_when_approvals_empty() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(60),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, op_started) = make_chaos_engine(
        vec![ChaosBehavior::RequestPermissionThenDropPeer],
        true,
        timeouts,
    )
    .await;
    let sid = "sess-perm-eof-flags";
    create_session(&engine, sid).await;

    let started = op_started.notified();
    engine
        .handle_envelope(Envelope::new(
            "perm-eof-p1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "trigger permission then eof" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "perm-eof-p1", "perm_eof_ack").await;
    tokio::time::timeout(Duration::from_secs(1), started)
        .await
        .expect("permission request emitted");

    // Wait until session enters NeedsPermission, then simulate `self.inner.approvals` already
    // having been drained concurrently (e.g. racing `approval.decide`) before `PeerEvent::Closed`.
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let needs_perm = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                sess.state.header.status == SessionStatus::NeedsPermission
                    && sess.state.header.has_pending_permission
            };
            if needs_perm {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("session entered NeedsPermission");

    {
        let mut approvals = engine.inner.approvals.lock().await;
        approvals.clear();
    }

    // Peer drops shortly after -> PeerEvent::Closed must clear `has_pending_permission` and
    // `has_pending_question` without relying on `cancel_pending_approvals_for_session` finding
    // entries in `self.inner.approvals`.
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let settled = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                sess.state.header.status == SessionStatus::Error
                    && !sess.state.header.has_pending_permission
                    && !sess.state.header.has_pending_question
            };
            if settled {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("PeerEvent::Closed must clear has_pending_permission even when approvals map is empty");

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_perm_eof").await;
}

/// Regression: reserving Turn 2 on an `Idle` session that has a lingering detached daemon waiter
/// must clear `detached_bg_wait_gen`, `foreground_yield_tx`, and `active_turn_cancel` so a
/// `prompt.cancel` arriving before Step 1 sets `cancel_before_turn_start = true` and arms the
/// cancel watchdog instead of stealing Turn 1's stale `bg_cancel_tx`.
#[tokio::test]
async fn regression_turn2_reservation_clears_detached_daemon_cancel_channel() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(60),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, _started) = make_chaos_engine(
        vec![ChaosBehavior::DaemonYieldThenResolveDuringCompact],
        true,
        timeouts,
    )
    .await;
    let sid = "sess-turn2-clears-bg-cancel";
    create_session(&engine, sid).await;

    // 1. Launch daemon prompt and wait until Turn 1 yields cleanly to `Idle` with detached waiter.
    engine
        .handle_envelope(Envelope::new(
            "bg-t1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "start daemon" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "bg-t1", "bg_t1_ack").await;
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let yielded = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                sess.state.header.status == SessionStatus::Idle
                    && sess.detached_bg_wait_gen.is_some()
                    && sess.active_turn_cancel.is_some()
            };
            if yielded {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Turn 1 must yield with detached_bg_wait_gen and active_turn_cancel set");

    // 2. Reserve Turn 2 via `try_reserve_turn_status` (simulating Turn 2 awaiting a `before_prompt`
    //    hook before Step 1 registers its own cancel sender).
    {
        let mut map = engine.inner.sessions.lock().await;
        let sess = map.get_mut(sid).unwrap();
        assert!(crate::runtime::prompt::try_reserve_turn_status_for_test(
            sess
        ));
        assert!(sess.detached_bg_wait_gen.is_none());
        assert!(sess.foreground_yield_tx.is_none());
        assert!(sess.active_turn_cancel.is_none());
    }

    // 3. `prompt.cancel` during the pre-Step-1 window must set `cancel_before_turn_start = true`
    //    and arm the `cancel_grace` watchdog (not steal Turn 1's stale `bg_cancel_tx`).
    engine
        .handle_envelope(Envelope::new(
            "bg-t2-cancel",
            "prompt.cancel",
            now_rfc3339(),
            json!({ "sessionId": sid }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "bg-t2-cancel", "bg_t2_cancel_ack").await;

    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get(sid).unwrap();
        assert!(
            sess.cancel_before_turn_start || sess.state.header.status == SessionStatus::Idle,
            "cancel during Turn 2 reservation must set cancel_before_turn_start or settle Idle"
        );
    }

    // Watchdog settles the reserved turn within `cancel_grace`.
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let idle = {
                let map = engine.inner.sessions.lock().await;
                map.get(sid).unwrap().state.header.status == SessionStatus::Idle
            };
            if idle {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("watchdog must settle cancelled Turn 2 reservation back to Idle");

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_bg_turn2_cancel")
        .await;
}

/// Regression: if `active_turn_cancel` is dropped without sending while `run_prompt_turn` is in
/// Step 2.5 (`configOverrides`) and the turn is not superseded, Step 3 must NOT re-poll the
/// completed `oneshot::Receiver` (which would panic `"polled after completion"` in Tokio).
#[tokio::test]
async fn regression_step25_dropped_cancel_sender_never_panics_step3_poll() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(60),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, op_started) = make_chaos_engine(
        vec![ChaosBehavior::SlowPerTurnConfigOverrideThenSucceed],
        true,
        timeouts,
    )
    .await;
    let sid = "sess-step25-closed-rx";
    create_session(&engine, sid).await;

    // Warm up connection on Turn 1.
    engine
        .handle_envelope(Envelope::new(
            "rx-t1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "warm up" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "rx-t1", "rx_t1_ack").await;
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let idle = {
                let map = engine.inner.sessions.lock().await;
                map.get(sid).unwrap().state.header.status == SessionStatus::Idle
            };
            if idle {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("warm up settled");

    // Start Turn 2 with slow `configOverrides` so we can drop `active_turn_cancel` mid-Step 2.5.
    let started = op_started.notified();
    engine
        .handle_envelope(Envelope::new(
            "rx-t2",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": sid,
                "prompt": "step25-closed-rx-ok",
                "configOverrides": { "model": "m2" }
            }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "rx-t2", "rx_t2_ack").await;
    tokio::time::timeout(Duration::from_secs(1), started)
        .await
        .expect("Step 2.5 set_config_option RPC should start");

    // Drop `active_turn_cancel` without sending while Turn 2 still owns `active_turn_gen`.
    {
        let mut map = engine.inner.sessions.lock().await;
        let sess = map.get_mut(sid).unwrap();
        let _dropped = sess.active_turn_cancel.take();
    }

    // Turn 2 must proceed into Step 3 without panicking and finish cleanly with its reply.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                let replied = sess.state.entries.iter().any(|e| {
                    matches!(
                        e,
                        TranscriptEntry::AssistantMessage { text, is_streaming: false, .. }
                            if text.contains("step25-closed-rx-ok")
                    )
                });
                replied && sess.state.header.status == SessionStatus::Idle
            };
            if done {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Turn 2 must complete Step 3 cleanly without panicking on closed turn_cancel_rx");

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_step25_closed_rx")
        .await;
}

/// Regression: if `active_turn_cancel` is dropped without sending while `run_prompt_turn` is in
/// Step 2 (`ensure_connected`) with empty `config_overrides` and the turn is not superseded,
/// Step 2 must continue connecting (not cancel) and Step 3 must NOT re-poll the completed
/// `oneshot::Receiver`.
#[tokio::test]
async fn regression_step2_dropped_cancel_sender_with_empty_overrides_never_panics_step3_poll() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(60),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, op_started) = make_chaos_engine(
        vec![ChaosBehavior::SlowSessionNewThenSucceed],
        true,
        timeouts,
    )
    .await;
    let sid = "sess-step2-closed-rx";
    create_session(&engine, sid).await;

    let started = op_started.notified();
    engine
        .handle_envelope(Envelope::new(
            "s2-t1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "step2-closed-rx-ok" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "s2-t1", "s2_t1_ack").await;
    tokio::time::timeout(Duration::from_secs(1), started)
        .await
        .expect("Step 2 session/new RPC should start");

    // Drop `active_turn_cancel` without sending while Turn 1 is still owned in Step 2.
    {
        let mut map = engine.inner.sessions.lock().await;
        let sess = map.get_mut(sid).unwrap();
        let _dropped = sess.active_turn_cancel.take();
    }

    // Turn 1 must finish connecting, skip `try_recv()` safely, and complete Step 3 cleanly.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                let replied = sess.state.entries.iter().any(|e| {
                    matches!(
                        e,
                        TranscriptEntry::AssistantMessage { text, is_streaming: false, .. }
                            if text.contains("step2-closed-rx-ok")
                    )
                });
                replied && sess.state.header.status == SessionStatus::Idle
            };
            if done {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Turn 1 must complete Step 3 cleanly without cancelling or panicking on closed rx");

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_step2_closed_rx")
        .await;
}

/// Regression (B1): a pre-spawned `run_prompt_turn` task whose reservation was cancelled and
/// superseded by a newer turn BEFORE Tokio first polled it must exit immediately on its exact
/// `initial_gen` mismatch and NEVER hijack the newer turn's generation or dispatch concurrently.
#[tokio::test]
async fn regression_cancelled_pre_spawn_turn_never_hijacks_newer_turn_generation() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(80),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, _op_started) = make_chaos_engine(
        vec![ChaosBehavior::Healthy {
            advertise_compact_rpc: true,
        }],
        true,
        timeouts,
    )
    .await;
    let sid = "sess-b1-pre-spawn-gen";
    create_session(&engine, sid).await;

    // Step 1: Reserve Turn A (`gen_a`) under lock without polling `run_prompt_turn` yet.
    let gen_a = {
        let mut map = engine.inner.sessions.lock().await;
        let sess = map.get_mut(sid).unwrap();
        super::super::prompt::try_reserve_turn_status_gen_for_test(sess)
            .expect("reserve Turn A generation")
    };
    let stale_item = super::super::QueuedPrompt {
        id: "stale-turn-a".to_string(),
        prompt: "STALE_PROMPT_A_MUST_NOT_RUN".to_string(),
        blocks: vec![ContentBlock::Text {
            text: "STALE_PROMPT_A_MUST_NOT_RUN".to_string(),
        }],
        attachments: Vec::new(),
        invoked_skill_label: None,
        compat_notice: None,
        workflow_mode_name: None,
        sender_device_name: None,
        source_session_id: None,
        source_session_title: None,
        delegation_depth: None,
        delegation_chain: Vec::new(),
        config_overrides: BTreeMap::new(),
        restore_config_after_turn: BTreeMap::new(),
        created_at: now_rfc3339(),
        suppress_user_entry: false,
        before_prompt_evaluated: false,
    };

    // Step 2: Cancel the cold session (settling back to Idle and advancing `active_turn_gen`),
    // then send fresh Prompt B and let it complete.
    engine
        .handle_envelope(Envelope::new(
            "b1-cancel",
            "prompt.cancel",
            now_rfc3339(),
            json!({ "sessionId": sid }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "b1-cancel", "b1_cancel_ack").await;

    engine
        .handle_envelope(Envelope::new(
            "b1-prompt-b",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "FRESH_PROMPT_B" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "b1-prompt-b", "b1_prompt_b_ack").await;

    // Step 3: Poll stale Turn A now (while Turn B is active or just finished).
    engine
        .run_prompt_turn(sid.to_string(), stale_item, gen_a)
        .await;

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                let b_replied = sess.state.entries.iter().any(|e| {
                    matches!(
                        e,
                        TranscriptEntry::AssistantMessage { text, is_streaming: false, .. }
                            if text.contains("FRESH_PROMPT_B")
                    )
                });
                b_replied && sess.state.header.status == SessionStatus::Idle
            };
            if done {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Prompt B must complete cleanly");

    let map = engine.inner.sessions.lock().await;
    let sess = map.get(sid).unwrap();
    let stale_ran = sess.state.entries.iter().any(|e| match e {
        TranscriptEntry::UserPrompt { text, .. }
        | TranscriptEntry::AssistantMessage { text, .. } => {
            text.contains("STALE_PROMPT_A_MUST_NOT_RUN")
        }
        _ => false,
    });
    assert!(
        !stale_ran,
        "Cancelled pre-spawn Turn A must never append or execute after Prompt B took over"
    );
    drop(map);

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_b1_pre_spawn").await;
}

/// Regression (B2): cancelling a cold compaction while `ensure_connected` is in flight must drop
/// `connect_fut` immediately (without parking for `cancel_grace`) and must NEVER dispatch
/// `_polyglot/compact` or commit `Completed` if `ensure_connected` finishes after cancel.
#[tokio::test]
async fn regression_compaction_cancel_during_cold_connect_aborts_immediately_without_dispatch() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(10),
        session_setup: Duration::from_secs(10),
        // Intentionally long cancel_grace (3s) so any bug parking inside `cancel_grace`
        // during cold connect blows past the 500ms assertion bound.
        cancel_grace: Duration::from_secs(3),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };

    // Case 1: Hung `session/new` during cold compaction -> single `prompt.cancel` settles
    // well before the 3s `cancel_grace`.
    {
        let (engine, mut rx, op_started) = make_chaos_engine(
            vec![
                ChaosBehavior::HangOnSessionSetup,
                ChaosBehavior::Healthy {
                    advertise_compact_rpc: true,
                },
            ],
            true,
            timeouts.clone(),
        )
        .await;
        let sid = "sess-b2-cold-connect-hang";
        create_session(&engine, sid).await;

        let started = op_started.notified();
        engine
            .handle_envelope(Envelope::new(
                "b2-compact-1",
                "session.compact",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let _ = wait_for_correlation(&mut rx, "b2-compact-1", "b2_compact_1_ack").await;
        tokio::time::timeout(Duration::from_secs(1), started)
            .await
            .expect("cold compaction should reach session/new");

        let cancel_t0 = Instant::now();
        engine
            .handle_envelope(Envelope::new(
                "b2-cancel-1",
                "prompt.cancel",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let _ = wait_for_correlation(&mut rx, "b2-cancel-1", "b2_cancel_1_ack").await;

        tokio::time::timeout(Duration::from_millis(500), async {
            loop {
                let settled = {
                    let map = engine.inner.sessions.lock().await;
                    let sess = map.get(sid).unwrap();
                    !sess.compacting
                        && sess.active_compaction_gen.is_none()
                        && !sess.state.usage.compaction_in_progress
                        && sess.state.header.status == SessionStatus::Idle
                        && sess.state.entries.iter().any(|e| {
                            matches!(
                                e,
                                TranscriptEntry::Compaction {
                                    status: CompactionStatus::Cancelled,
                                    ..
                                }
                            )
                        })
                };
                if settled {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("cold compaction cancel must settle immediately without waiting 3s cancel_grace");
        assert!(
            cancel_t0.elapsed() < Duration::from_secs(1),
            "cancel during cold connect took {:?}, expected immediate abort",
            cancel_t0.elapsed()
        );

        assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_b2_hang").await;
    }

    // Case 2: Slow `session/new` (80ms) cancelled mid-connect must end `Cancelled`, never `Completed`.
    {
        let (engine, mut rx, op_started) = make_chaos_engine(
            vec![
                ChaosBehavior::SlowSessionNewThenSucceed,
                ChaosBehavior::Healthy {
                    advertise_compact_rpc: true,
                },
            ],
            true,
            timeouts,
        )
        .await;
        let sid = "sess-b2-cold-connect-slow";
        create_session(&engine, sid).await;

        let started = op_started.notified();
        engine
            .handle_envelope(Envelope::new(
                "b2-compact-2",
                "session.compact",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let _ = wait_for_correlation(&mut rx, "b2-compact-2", "b2_compact_2_ack").await;
        tokio::time::timeout(Duration::from_secs(1), started)
            .await
            .expect("slow session/new should start");

        engine
            .handle_envelope(Envelope::new(
                "b2-cancel-2",
                "prompt.cancel",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let _ = wait_for_correlation(&mut rx, "b2-cancel-2", "b2_cancel_2_ack").await;

        tokio::time::timeout(Duration::from_millis(500), async {
            loop {
                let settled = {
                    let map = engine.inner.sessions.lock().await;
                    let sess = map.get(sid).unwrap();
                    !sess.compacting && sess.state.header.status == SessionStatus::Idle
                };
                if settled {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("cancelled slow cold compaction must settle immediately");

        let map = engine.inner.sessions.lock().await;
        let sess = map.get(sid).unwrap();
        let any_completed = sess.state.entries.iter().any(|e| {
            matches!(
                e,
                TranscriptEntry::Compaction {
                    status: CompactionStatus::Completed,
                    ..
                }
            )
        });
        assert!(
            !any_completed,
            "cancelled cold compaction must never dispatch RPC or commit CompactionStatus::Completed"
        );
        drop(map);

        assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_b2_slow").await;
    }
}

/// Regression (B3): a pre-reserved compaction task cancelled before it first polls must NEVER
/// ABA-steal a subsequent `session.compact` reservation.
#[tokio::test]
async fn regression_pre_reserved_compaction_aba_cancelled_task_never_steals_second_pass() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(80),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, _op_started) = make_chaos_engine(
        vec![ChaosBehavior::Healthy {
            advertise_compact_rpc: true,
        }],
        true,
        timeouts,
    )
    .await;
    let sid = "sess-b3-compact-aba";
    create_session(&engine, sid).await;

    // Step 1: Atomically pre-reserve Compaction #1 without polling `execute_session_compaction`.
    let reservation_1 = {
        let mut map = engine.inner.sessions.lock().await;
        let sess = map.get_mut(sid).unwrap();
        super::super::prompt::try_reserve_compaction_for_test(sess).expect("reserve Compaction #1")
    };

    // Step 2: Cancel pre-reserved Compaction #1, then trigger Compaction #2.
    engine
        .handle_envelope(Envelope::new(
            "b3-cancel",
            "prompt.cancel",
            now_rfc3339(),
            json!({ "sessionId": sid }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "b3-cancel", "b3_cancel_ack").await;

    engine
        .handle_envelope(Envelope::new(
            "b3-compact-2",
            "session.compact",
            now_rfc3339(),
            json!({ "sessionId": sid, "instructions": "fresh-pass-2" }),
        ))
        .await;
    let ack2 = wait_for_correlation(&mut rx, "b3-compact-2", "b3_compact_2_ack").await;
    assert_eq!(ack2.message_type, "ack", "Compaction #2 must be accepted");

    // Step 3: Poll stale Compaction #1 — it must exit immediately with `Ok(false)` without
    // interfering with or stealing Compaction #2.
    let stale_res = engine
        .execute_session_compaction(
            sid,
            Some("stale-pass-1".to_string()),
            crate::acp::CompactionTrigger::Manual,
            Some(reservation_1),
        )
        .await
        .expect("stale compaction exit should not error");
    assert!(
        !stale_res,
        "cancelled pre-reserved Compaction #1 must return Ok(false) and never steal Compaction #2"
    );

    // Wait for Compaction #2 to finish cleanly and verify exactly one Completed compaction entry.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                !sess.compacting
                    && sess.state.header.status == SessionStatus::Idle
                    && sess.state.entries.iter().any(|e| {
                        matches!(
                            e,
                            TranscriptEntry::Compaction {
                                status: CompactionStatus::Completed,
                                ..
                            }
                        )
                    })
            };
            if done {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Compaction #2 must complete cleanly");

    let compact_count = {
        let map = engine.inner.sessions.lock().await;
        map.get(sid)
            .unwrap()
            .state
            .entries
            .iter()
            .filter(|e| matches!(e, TranscriptEntry::Compaction { .. }))
            .count()
    };
    assert_eq!(
        compact_count, 1,
        "only Compaction #2 should have executed; stale Compaction #1 must not emit an entry"
    );

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_b3_compact_aba")
        .await;
}

/// Regression (R11-B1): when `session.compact` interrupts a hot turn parked in Step 2.5
/// (`configOverrides` RPC hung via `HangOnPerTurnConfigOverride`), `run_prompt_turn` must
/// consume `sess.pending_compaction`, execute the scheduled compaction cleanly, leave
/// `sess.pending_compaction == None`, and never permanently wedge subsequent `session.compact`
/// calls with `already_compacting`.
#[tokio::test]
async fn regression_session_compact_during_hung_step25_config_override_executes_without_stranding()
{
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(80),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, op_started) = make_chaos_engine(
        vec![
            ChaosBehavior::HangOnPerTurnConfigOverride,
            ChaosBehavior::Healthy {
                advertise_compact_rpc: true,
            },
        ],
        true,
        timeouts,
    )
    .await;
    let sid = "sess-r11-b1-compact-step25";
    create_session(&engine, sid).await;

    // Warm up a hot live connection first (`sess.live.is_some()` and `acp_session_id.is_some()`).
    engine
        .handle_envelope(Envelope::new(
            "r11-warm",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "warm up" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "r11-warm", "r11_warm_ack").await;
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let idle = {
                let map = engine.inner.sessions.lock().await;
                map.get(sid).unwrap().state.header.status == SessionStatus::Idle
            };
            if idle {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("warm up settled");

    // Start Turn 2 with a hung Step 2.5 `configOverrides` RPC (`model: "m2"`).
    let started = op_started.notified();
    engine
        .handle_envelope(Envelope::new(
            "r11-t2",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": sid,
                "prompt": "blocked in step 2.5",
                "configOverrides": { "model": "m2" }
            }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "r11-t2", "r11_t2_ack").await;
    tokio::time::timeout(Duration::from_secs(1), started)
        .await
        .expect("Step 2.5 config override RPC should start and hang");

    // Trigger `session.compact` while Turn 2 is hung in Step 2.5 -> `ScheduledCancelNow`.
    engine
        .handle_envelope(Envelope::new(
            "r11-compact",
            "session.compact",
            now_rfc3339(),
            json!({ "sessionId": sid, "instructions": "compact during step25" }),
        ))
        .await;
    let compact_ack = wait_for_correlation(&mut rx, "r11-compact", "r11_compact_ack").await;
    assert_eq!(
        compact_ack.message_type, "ack",
        "session.compact during Step 2.5 should schedule cleanly: {compact_ack:?}"
    );

    // Scheduled compaction must actually execute and complete on the fresh peer,
    // leaving `pending_compaction == None`, `compacting == false`, and `status == Idle`.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                !sess.compacting
                    && sess.pending_compaction.is_none()
                    && sess.active_compaction_gen.is_none()
                    && sess.state.header.status == SessionStatus::Idle
                    && sess.state.entries.iter().any(|e| {
                        matches!(
                            e,
                            TranscriptEntry::Compaction {
                                status: CompactionStatus::Completed,
                                ..
                            }
                        )
                    })
            };
            if done {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("scheduled compaction interrupting Step 2.5 must execute and never strand pending_compaction");

    // A subsequent `session.compact` must also be accepted (proving zero `already_compacting` wedge).
    engine
        .handle_envelope(Envelope::new(
            "r11-compact-2",
            "session.compact",
            now_rfc3339(),
            json!({ "sessionId": sid }),
        ))
        .await;
    let compact_ack2 = wait_for_correlation(&mut rx, "r11-compact-2", "r11_compact_2_ack").await;
    assert_eq!(
        compact_ack2.message_type, "ack",
        "follow-up session.compact must never fail with already_compacting: {compact_ack2:?}"
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let idle = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                !sess.compacting
                    && sess.pending_compaction.is_none()
                    && sess.state.header.status == SessionStatus::Idle
            };
            if idle {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("follow-up compaction must complete cleanly");

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_r11_b1_step25").await;
}

/// Regression (R12-F2): when a detached background waiter completes (`DetachedWaitOutcome::Completed`),
/// it MUST reset a stale `steer_phase` (even when `steer_buffer` is empty), clear
/// `has_pending_permission`/`has_pending_question`, and atomically drain any orphaned approval
/// entries from `engine.inner.approvals`.
#[tokio::test]
async fn regression_r12_detached_wait_completed_clears_steer_phase_and_orphaned_approval() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(80),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        background_yield_debounce: Duration::from_millis(15),
        ..TimeoutBudget::default()
    };
    let release = Arc::new(Notify::new());
    let (engine, mut rx, op_started) = make_chaos_engine(
        vec![ChaosBehavior::DaemonYieldThenPermissionAndResolve {
            release: Arc::clone(&release),
        }],
        true,
        timeouts,
    )
    .await;
    let sid = "sess-r12-detached-complete";
    create_session(&engine, sid).await;

    let perm_notified = op_started.notified();
    engine
        .handle_envelope(Envelope::new(
            "r12-bg-1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "launch daemon" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "r12-bg-1", "r12_bg_1_ack").await;
    tokio::time::timeout(Duration::from_secs(2), perm_notified)
        .await
        .expect("detached daemon should emit permission request");

    // Wait until the permission request has landed in `approvals` and flipped `NeedsPermission`,
    // then simulate a stale non-Idle `steer_phase` with an empty `steer_buffer` before `end_turn`.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let ready = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                sess.detached_bg_wait_gen.is_some() && sess.state.header.has_pending_permission
            };
            if ready {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("detached daemon permission request should register pending approval");

    {
        let mut map = engine.inner.sessions.lock().await;
        let sess = map.get_mut(sid).unwrap();
        sess.steer_phase = SteerPhase::Cancelling;
    }
    release.notify_one();

    // Detached waiter settles via `DetachedWaitOutcome::Completed` and must clear everything.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let settled = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                sess.detached_bg_wait_gen.is_none()
                    && sess.state.header.status == SessionStatus::Idle
            };
            if settled {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("detached waiter must settle cleanly to Idle");

    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get(sid).unwrap();
        assert_eq!(sess.steer_phase, SteerPhase::Idle);
        assert!(!sess.state.header.has_pending_permission);
        assert!(!sess.state.header.has_pending_question);
    }
    {
        let approvals = engine.inner.approvals.lock().await;
        let remaining = approvals
            .values()
            .filter(|entry| entry.event.session_id == sid)
            .count();
        assert_eq!(
            remaining, 0,
            "DetachedWaitOutcome::Completed must atomically drain orphaned approvals"
        );
    }

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_r12_detached").await;
}

/// Regression (R12-F3): if `prompt.cancel` marks `cancel_before_turn_start = true` while a hot
/// session's reserved turn has not yet reached Step 1 and a racing Tier-2 `Steer` prompt lands
/// in `steer_buffer` before Step 1 acquires the lock, Step 1 MUST drop the cancelled prompt AND
/// drain + execute that steered prompt instead of stranding `steer_buffer` and `steer_phase`.
#[tokio::test]
async fn regression_r12_step1_cancel_before_turn_start_drains_racing_steer() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_secs(2),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, _op_started) = make_chaos_engine(vec![], true, timeouts).await;
    let sid = "sess-r12-step1-racing-steer";
    create_session(&engine, sid).await;

    // Warm up a hot live connection (`sess.live.is_some()`).
    engine
        .handle_envelope(Envelope::new(
            "r12-s1-warm",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "warm" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "r12-s1-warm", "r12_s1_warm").await;
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let idle = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                sess.live.is_some() && sess.state.header.status == SessionStatus::Idle
            };
            if idle {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("hot session warmed");

    // Reserve Turn 2 (simulating `run_prompt_turn` awaiting a `FailOpen` `before_prompt` hook
    // before entering Step 1).
    let reserved_gen = {
        let mut map = engine.inner.sessions.lock().await;
        let sess = map.get_mut(sid).unwrap();
        crate::runtime::prompt::try_reserve_turn_status_gen_for_test(sess)
            .expect("reserve Turn 2 on hot idle session")
    };

    // Cancel Turn 2 before Step 1 -> deterministically sets `cancel_before_turn_start = true`
    // while leaving `status == Running` until Step 1 or the 2s watchdog settles it.
    engine
        .handle_envelope(Envelope::new(
            "r12-s1-cancel",
            "prompt.cancel",
            now_rfc3339(),
            json!({ "sessionId": sid }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "r12-s1-cancel", "r12_s1_cancel").await;
    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get(sid).unwrap();
        assert!(
            sess.cancel_before_turn_start,
            "cancel before Step 1 must set cancel_before_turn_start"
        );
    }

    // Race a Tier-2 `Steer` prompt into `steer_buffer` before Turn 2 enters Step 1.
    engine
        .handle_envelope(Envelope::new(
            "r12-s1-steer",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": sid,
                "prompt": "racing-steer-prompt",
                "dispatchMode": "steer"
            }),
        ))
        .await;
    let steer_ack = wait_for_correlation(&mut rx, "r12-s1-steer", "r12_s1_steer").await;
    assert_eq!(steer_ack.message_type, "ack");
    assert_eq!(
        steer_ack.payload["detail"],
        json!("steer_cancelling"),
        "racing steer must land in steer_buffer during pre-Step-1 cancel window: {steer_ack:?}"
    );
    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get(sid).unwrap();
        assert_eq!(sess.steer_buffer.len(), 1);
        assert_eq!(sess.steer_phase, SteerPhase::Cancelling);
    }

    // Now drive Turn 2 into Step 1. It MUST drop `"cancelled before step 1"` AND drain + execute
    // `"racing-steer-prompt"` cleanly without stranding `steer_buffer`/`steer_phase`.
    let cancelled_item = super::super::QueuedPrompt {
        id: "q-cancelled-pre-s1".to_string(),
        prompt: "cancelled before step 1".to_string(),
        blocks: vec![ContentBlock::Text {
            text: "cancelled before step 1".to_string(),
        }],
        attachments: Vec::new(),
        invoked_skill_label: None,
        compat_notice: None,
        workflow_mode_name: None,
        sender_device_name: None,
        source_session_id: None,
        source_session_title: None,
        delegation_depth: None,
        delegation_chain: Vec::new(),
        config_overrides: BTreeMap::new(),
        restore_config_after_turn: BTreeMap::new(),
        created_at: now_rfc3339(),
        suppress_user_entry: false,
        before_prompt_evaluated: true,
    };
    engine
        .run_prompt_turn(sid.to_string(), cancelled_item, reserved_gen)
        .await;

    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get(sid).unwrap();
        assert_eq!(sess.state.header.status, SessionStatus::Idle);
        assert!(sess.steer_buffer.is_empty());
        assert_eq!(sess.steer_phase, SteerPhase::Idle);
        assert!(!sess.cancel_before_turn_start);
        assert!(
            !sess.state.entries.iter().any(|e| {
                matches!(
                    e,
                    TranscriptEntry::UserPrompt { text, .. }
                        | TranscriptEntry::AssistantMessage { text, .. }
                        if text.contains("cancelled before step 1")
                )
            }),
            "cancelled Turn 2 prompt must never be resurrected"
        );
        assert!(
            sess.state.entries.iter().any(|e| {
                matches!(
                    e,
                    TranscriptEntry::AssistantMessage { text, is_streaming: false, .. }
                        if text.contains("racing-steer-prompt")
                )
            }),
            "racing Tier-2 steer prompt must execute end-to-end"
        );
    }

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_r12_step1_steer")
        .await;
}

/// Regression (R12-F1): after a foreground turn yields to background (`YieldedToBackground`),
/// if `session.compact` takes `active_turn_cancel` before the foreground turn reaches Step 4's
/// `restore_after_turn` cleanup, the guard must still defer teardown to the detached waiter and
/// allow compaction to run and settle cleanly without stranding state.
#[tokio::test]
async fn regression_r12_yielded_to_background_compact_takeover_never_strands() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(80),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        background_yield_debounce: Duration::from_millis(15),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, _started) = make_chaos_engine(
        vec![ChaosBehavior::DaemonYieldThenResolveDuringCompact],
        true,
        timeouts,
    )
    .await;
    let sid = "sess-r12-yield-compact-race";
    create_session(&engine, sid).await;

    engine
        .handle_envelope(Envelope::new(
            "r12-yc-t1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "start daemon for compact race" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "r12-yc-t1", "r12_yc_t1_ack").await;

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let yielded = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                sess.state.header.status == SessionStatus::Idle
                    && sess.detached_bg_wait_gen.is_some()
                    && sess.active_turn_cancel.is_some()
            };
            if yielded {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("daemon turn must yield to Idle with detached waiter active");

    // Immediately trigger `session.compact` while `detached_bg_wait_gen` is still live.
    engine
        .handle_envelope(Envelope::new(
            "r12-yc-compact",
            "session.compact",
            now_rfc3339(),
            json!({ "sessionId": sid }),
        ))
        .await;
    let compact_ack = wait_for_correlation(&mut rx, "r12-yc-compact", "r12_yc_compact_ack").await;
    assert_eq!(compact_ack.message_type, "ack");

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                !sess.compacting
                    && sess.active_compaction_gen.is_none()
                    && sess.pending_compaction.is_none()
                    && sess.detached_bg_wait_gen.is_none()
                    && sess.state.header.status == SessionStatus::Idle
                    && sess.state.entries.iter().any(|e| {
                        matches!(
                            e,
                            TranscriptEntry::Compaction {
                                status: CompactionStatus::Completed,
                                ..
                            }
                        )
                    })
            };
            if done {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("compaction taking over active_turn_cancel after yield must complete cleanly");

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_r12_yield_compact")
        .await;
}

/// Regression (R13-B1): `session.disconnect(evict: false)` while a foreground `tool_call` is
/// `in_progress` MUST reset `SemanticEventAggregator` (`on_agent_disconnected`), so a subsequent
/// Turn 2 does not inherit ghost `active_foreground` tools that permanently block mid-turn
/// `session.compact` or graceful Tier-2 `Steer` awaiting a non-existent tool boundary.
#[tokio::test]
async fn regression_r13_disconnect_clears_semantic_foreground_tools_for_next_turn_compact() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(80),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, op_started) = make_chaos_engine(
        vec![
            ChaosBehavior::HangOnPromptTurn {
                ignore_cancel: true,
            },
            ChaosBehavior::HangOnPromptTurnNoTools {
                ignore_cancel: true,
            },
            ChaosBehavior::Healthy {
                advertise_compact_rpc: true,
            },
        ],
        true,
        timeouts,
    )
    .await;
    let sid = "sess-r13-disconnect-semantic";
    create_session(&engine, sid).await;

    // Turn 1 enters an `in_progress` foreground tool call and hangs.
    let t1_started = op_started.notified();
    engine
        .handle_envelope(Envelope::new(
            "r13-b1-t1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "turn 1 with hung foreground tool" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "r13-b1-t1", "r13_b1_t1").await;
    tokio::time::timeout(Duration::from_secs(1), t1_started)
        .await
        .expect("Turn 1 reached upstream");
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let has_fg = {
                let map = engine.inner.sessions.lock().await;
                map.get(sid).unwrap().semantic.has_active_foreground_tools()
            };
            if has_fg {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("Turn 1 registered an active foreground tool");

    // Disconnect (`evict: false`) must clear `semantic.active_foreground`.
    engine
        .handle_envelope(Envelope::new(
            "r13-b1-disc",
            "session.disconnect",
            now_rfc3339(),
            json!({ "sessionId": sid, "evict": false }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "r13-b1-disc", "r13_b1_disc").await;
    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get(sid).unwrap();
        assert!(
            !sess.semantic.has_active_foreground_tools(),
            "session.disconnect must clear stale semantic active_foreground tools"
        );
    }

    // Turn 2 runs on a fresh connection with streaming text and NO foreground tools.
    let t2_started = op_started.notified();
    engine
        .handle_envelope(Envelope::new(
            "r13-b1-t2",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "turn 2 streaming without tools" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "r13-b1-t2", "r13_b1_t2").await;
    tokio::time::timeout(Duration::from_secs(1), t2_started)
        .await
        .expect("Turn 2 reached upstream");

    // Mid-Turn 2 `session.compact` must cancel immediately (NOT wait forever for ghost tool).
    engine
        .handle_envelope(Envelope::new(
            "r13-b1-compact",
            "session.compact",
            now_rfc3339(),
            json!({ "sessionId": sid }),
        ))
        .await;
    let compact_ack = wait_for_correlation(&mut rx, "r13-b1-compact", "r13_b1_compact").await;
    assert_eq!(compact_ack.message_type, "ack");

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                !sess.compacting
                    && sess.pending_compaction.is_none()
                    && sess.state.header.status == SessionStatus::Idle
                    && sess.state.entries.iter().any(|e| {
                        matches!(
                            e,
                            TranscriptEntry::Compaction {
                                status: CompactionStatus::Completed,
                                ..
                            }
                        )
                    })
            };
            if done {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("mid-turn compaction on Turn 2 must not wedge waiting on Turn 1 ghost tool");

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_r13_b1").await;
}

/// Regression (R13-B2): during the pre-reserved compaction window (`sess.compacting == true` but
/// `compaction_in_progress == false`, `status == Idle`), a late `session/request_permission`
/// incoming request on the hot connection MUST NOT register or flip `status` to `NeedsPermission`,
/// so neither `prompt.cancel` nor `forceInterrupt` steer can wedge the session.
#[tokio::test]
async fn regression_r13_pre_reserved_compaction_rejects_late_permission_and_never_wedges() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(80),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, _started) = make_chaos_engine(vec![], true, timeouts).await;
    let sid = "sess-r13-prereserved-perm";
    create_session(&engine, sid).await;

    // Warm up a hot live connection (`sess.live.is_some()`, `active_conn_id == Some(cid)`).
    engine
        .handle_envelope(Envelope::new(
            "r13-b2-warm",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "warm" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "r13-b2-warm", "r13_b2_warm").await;
    let hot_conn_id = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let cid = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                if sess.state.header.status == SessionStatus::Idle && sess.live.is_some() {
                    sess.active_conn_id
                } else {
                    None
                }
            };
            if let Some(cid) = cid {
                return cid;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("hot connection established");

    // Pre-reserve compaction (`compacting == true`, `compaction_in_progress == false`, `Idle`).
    let (_reserved_gen, _cancel_rx) = {
        let mut map = engine.inner.sessions.lock().await;
        let sess = map.get_mut(sid).unwrap();
        crate::runtime::prompt::try_reserve_compaction_for_test(sess)
            .expect("pre-reserve compaction")
    };

    // Build a real `RequestResponder` from a duplex JSON-RPC peer and deliver a late
    // `session/request_permission` on `hot_conn_id` during the pre-reserved compaction window.
    let (client_read, mut server_write) = tokio::io::duplex(4096);
    let (server_read, client_write) = tokio::io::duplex(4096);
    let (peer, mut events) = crate::transport::JsonRpcPeer::spawn(client_read, client_write);
    let req = json!({
        "jsonrpc": "2.0",
        "id": 9113,
        "method": "session/request_permission",
        "params": {}
    });
    server_write
        .write_all(format!("{req}\n").as_bytes())
        .await
        .unwrap();
    let responder = loop {
        if let Some(crate::transport::PeerEvent::IncomingRequest(inc)) = events.recv().await {
            break inc.responder;
        }
    };
    let _keep = (peer, server_write, server_read, events);

    engine
        .register_and_emit_approval(
            sid,
            Some(hot_conn_id),
            "apr-r13-prereserved".to_string(),
            ApprovalRequestedEvent {
                approval_id: "apr-r13-prereserved".to_string(),
                node_id: Some("chaos-node".to_string()),
                session_id: sid.to_string(),
                branch_id: None,
                kind: ApprovalKind::Permission,
                received_at: now_rfc3339(),
                expires_at: None,
                permission: None,
                question: None,
            },
            responder,
            crate::runtime::ApprovalResponderKind::Permission,
        )
        .await;

    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get(sid).unwrap();
        assert_eq!(
            sess.state.header.status,
            SessionStatus::Idle,
            "late permission during pre-reserved compaction must not flip status to NeedsPermission"
        );
        assert!(!sess.state.header.has_pending_permission);
    }

    // Cancelling the pre-reserved compaction must cleanly release `compacting` and keep `Idle`.
    engine
        .handle_envelope(Envelope::new(
            "r13-b2-cancel",
            "prompt.cancel",
            now_rfc3339(),
            json!({ "sessionId": sid }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "r13-b2-cancel", "r13_b2_cancel").await;

    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get(sid).unwrap();
        assert!(!sess.compacting);
        assert!(sess.active_compaction_gen.is_none());
        assert_eq!(sess.state.header.status, SessionStatus::Idle);
    }

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_r13_b2").await;
}

/// Regression (R14-B1): when a `/compact` slash-prompt fallback emits a foreground `ToolCall`
/// and then times out / cancels, `finish_compaction_settlement` MUST settle
/// `SemanticEventAggregator` so a subsequent Turn 2 does not inherit ghost `active_foreground`
/// state that wedges mid-turn `session.compact` in `ScheduledAwaitingBoundary`.
#[tokio::test]
async fn regression_r14_compaction_settlement_clears_semantic_foreground_tool_for_next_turn_compact(
) {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_millis(120),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(80),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, op_started) = make_chaos_engine(
        vec![
            ChaosBehavior::SlashCompactRequestsPermissionThenHangs,
            ChaosBehavior::HangOnPromptTurnNoTools {
                ignore_cancel: true,
            },
            ChaosBehavior::Healthy {
                advertise_compact_rpc: true,
            },
        ],
        true,
        timeouts,
    )
    .await;
    let sid = "sess-r14-compact-semantic";
    create_session(&engine, sid).await;

    // 1. Trigger `/compact` fallback that emits `ToolCall(InProgress)` + permission request,
    //    then let it time out via `finish_compaction_settlement`.
    engine
        .handle_envelope(Envelope::new(
            "r14-b1-c1",
            "session.compact",
            now_rfc3339(),
            json!({ "sessionId": sid }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "r14-b1-c1", "r14_b1_c1").await;
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let settled = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                !sess.compacting
                    && !sess.state.usage.compaction_in_progress
                    && sess.state.header.status == SessionStatus::Idle
                    && sess.state.entries.iter().any(|e| {
                        matches!(
                            e,
                            TranscriptEntry::Compaction {
                                status: CompactionStatus::Failed,
                                ..
                            }
                        )
                    })
            };
            if settled {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed-out slash compaction must settle to Idle");

    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get(sid).unwrap();
        assert!(
            !sess.semantic.has_active_foreground_tools(),
            "finish_compaction_settlement must clear semantic active_foreground tools"
        );
    }

    // 2. Start Turn 2 on a fresh peer (streaming text, no foreground tools) and trigger mid-turn
    //    `session.compact`; it must cancel immediately and complete on Peer #3.
    let t2_started = op_started.notified();
    engine
        .handle_envelope(Envelope::new(
            "r14-b1-t2",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "turn 2 after failed slash compact" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "r14-b1-t2", "r14_b1_t2").await;
    tokio::time::timeout(Duration::from_secs(1), t2_started)
        .await
        .expect("Turn 2 reached upstream");

    engine
        .handle_envelope(Envelope::new(
            "r14-b1-c2",
            "session.compact",
            now_rfc3339(),
            json!({ "sessionId": sid }),
        ))
        .await;
    let c2_ack = wait_for_correlation(&mut rx, "r14-b1-c2", "r14_b1_c2").await;
    assert_eq!(c2_ack.message_type, "ack");

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let done = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                !sess.compacting
                    && sess.pending_compaction.is_none()
                    && sess.state.header.status == SessionStatus::Idle
                    && sess.state.entries.iter().any(|e| {
                        matches!(
                            e,
                            TranscriptEntry::Compaction {
                                status: CompactionStatus::Completed,
                                ..
                            }
                        )
                    })
            };
            if done {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("mid-turn compaction on Turn 2 must not wedge on ghost compaction tool");

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_r14_b1").await;
}

/// Regression (R14-B2): when a yielded `IsDaemon: true` background task is running on a hot peer
/// and a subsequent Turn 2 hits a forced-disconnect timeout (or unresponsive cancel) that kills
/// the subprocess via `detach_live()`, settlement MUST finalize the killed daemon's `InProgress`
/// `ToolCall` entry and mark its `SemanticEventAggregator` background task as no longer running.
#[tokio::test]
async fn regression_r14_forced_disconnect_turn_finalizes_daemon_entries_and_semantic_tasks() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(5),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(80),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_millis(150)),
        background_yield_debounce: Duration::from_millis(15),
        ..TimeoutBudget::default()
    };
    let (engine, mut rx, op_started) = make_chaos_engine(
        vec![
            ChaosBehavior::DaemonYieldThenHangNextTurn,
            ChaosBehavior::Healthy {
                advertise_compact_rpc: true,
            },
        ],
        true,
        timeouts,
    )
    .await;
    let sid = "sess-r14-forced-disconnect-daemon";
    create_session(&engine, sid).await;

    // 1. Start daemon Turn 1 and wait until it yields to `Idle` with an active background task.
    engine
        .handle_envelope(Envelope::new(
            "r14-b2-t1",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "start background daemon" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "r14-b2-t1", "r14_b2_t1").await;
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let yielded = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                sess.state.header.status == SessionStatus::Idle
                    && sess.detached_bg_wait_gen.is_some()
                    && sess.semantic.active_background_count() == 1
            };
            if yielded {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("daemon Turn 1 must yield with active background task");

    // 2. Dispatch Turn 2 on the same hot peer; it hangs past `prompt_turn` timeout (150ms),
    //    triggering `forced_disconnect` (`detach_live_handle_if_gen` + `mark_session_error_if_gen`).
    let t2_started = op_started.notified();
    engine
        .handle_envelope(Envelope::new(
            "r14-b2-t2",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": sid, "prompt": "hung turn 2 over running daemon" }),
        ))
        .await;
    let _ = wait_for_correlation(&mut rx, "r14-b2-t2", "r14_b2_t2").await;
    tokio::time::timeout(Duration::from_secs(1), t2_started)
        .await
        .expect("Turn 2 reached upstream and hung");

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let settled = {
                let map = engine.inner.sessions.lock().await;
                let sess = map.get(sid).unwrap();
                sess.state.header.status == SessionStatus::Error && sess.live.is_none()
            };
            if settled {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Turn 2 must time out and detach the wedged live peer");

    {
        let map = engine.inner.sessions.lock().await;
        let sess = map.get(sid).unwrap();
        assert_eq!(
            sess.semantic.active_background_count(),
            0,
            "forced-disconnect turn teardown must settle running semantic background tasks"
        );
        assert!(
            sess.state.entries.iter().all(|e| !matches!(
                e,
                TranscriptEntry::ToolCall {
                    status: ToolCallStatus::InProgress | ToolCallStatus::Pending,
                    ..
                }
            )),
            "forced-disconnect turn teardown must finalize killed daemon InProgress tool entries"
        );
    }

    assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_r14_b2").await;
}

/// Regression (R15-B1): when upstream emits a terminal `CompactionUpdate { status: Completed }`
/// (clearing `state.usage.compaction_in_progress = false`) while the `_polyglot/compact` RPC
/// remains hung ignoring cancel, neither `forceInterrupt` steer nor `prompt.cancel` may treat
/// compaction as pre-reserved (clearing `active_compaction_gen` underneath the active waiter)
/// or leave the session permanently wedged in `Running`.
#[tokio::test]
async fn regression_r15_terminal_compaction_update_before_hung_rpc_recovers_on_steer_and_cancel() {
    let timeouts = TimeoutBudget {
        compaction: Duration::from_secs(10),
        session_setup: Duration::from_secs(5),
        cancel_grace: Duration::from_millis(80),
        control_rpc: Duration::from_secs(5),
        prompt_turn: Some(Duration::from_secs(5)),
        ..TimeoutBudget::default()
    };

    // Case A: `forceInterrupt` steer after premature terminal `CompactionUpdate` + hung RPC.
    {
        let (engine, mut rx, op_started) = make_chaos_engine(
            vec![
                ChaosBehavior::CompactEmitsTerminalUpdateThenHangs,
                ChaosBehavior::Healthy {
                    advertise_compact_rpc: true,
                },
            ],
            true,
            timeouts.clone(),
        )
        .await;
        let sid = "sess-r15-term-upd-steer";
        create_session(&engine, sid).await;

        let started = op_started.notified();
        engine
            .handle_envelope(Envelope::new(
                "r15-a-cmp",
                "session.compact",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let _ = wait_for_correlation(&mut rx, "r15-a-cmp", "r15_a_cmp").await;
        tokio::time::timeout(Duration::from_secs(1), started)
            .await
            .expect("compact RPC started");

        // Wait until the inbound `CompactionUpdate(Completed)` clears `compaction_in_progress`
        // while `sess.compacting` and `sess.compaction_started` remain `true`.
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let ready = {
                    let map = engine.inner.sessions.lock().await;
                    let sess = map.get(sid).unwrap();
                    sess.compacting
                        && sess.compaction_started
                        && !sess.state.usage.compaction_in_progress
                };
                if ready {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("inbound CompactionUpdate(Completed) must clear usage.compaction_in_progress");

        // Send urgent `forceInterrupt` steer -> must interrupt active compaction (NOT fast-release
        // `active_compaction_gen` into a `Running` deadlock), tear down Peer #1 after
        // `cancel_grace`, and execute the steered prompt on Peer #2.
        engine
            .handle_envelope(Envelope::new(
                "r15-a-steer",
                "prompt.send",
                now_rfc3339(),
                json!({
                    "sessionId": sid,
                    "prompt": "r15-urgent-steer-after-term-update",
                    "dispatchMode": "steer",
                    "forceInterrupt": true
                }),
            ))
            .await;
        let steer_ack = wait_for_correlation(&mut rx, "r15-a-steer", "r15_a_steer").await;
        assert_eq!(steer_ack.message_type, "ack");
        assert_eq!(
            steer_ack.payload["detail"],
            json!("steer_cancelling"),
            "forceInterrupt steer must treat active compaction as started, not pre-reserved: {steer_ack:?}"
        );

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let done = {
                    let map = engine.inner.sessions.lock().await;
                    let sess = map.get(sid).unwrap();
                    let replied = sess.state.entries.iter().any(|e| {
                        matches!(
                            e,
                            TranscriptEntry::AssistantMessage { text, is_streaming: false, .. }
                                if text.contains("r15-urgent-steer-after-term-update")
                        )
                    });
                    replied
                        && !sess.compacting
                        && !sess.compaction_started
                        && sess.state.header.status == SessionStatus::Idle
                };
                if done {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("forceInterrupt steer must break hung compaction and execute steered prompt");

        assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_r15_a_steer")
            .await;
    }

    // Case B: `prompt.cancel` after premature terminal `CompactionUpdate` + hung RPC.
    {
        let (engine, mut rx, op_started) = make_chaos_engine(
            vec![
                ChaosBehavior::CompactEmitsTerminalUpdateThenHangs,
                ChaosBehavior::Healthy {
                    advertise_compact_rpc: true,
                },
            ],
            true,
            timeouts,
        )
        .await;
        let sid = "sess-r15-term-upd-cancel";
        create_session(&engine, sid).await;

        let started = op_started.notified();
        engine
            .handle_envelope(Envelope::new(
                "r15-b-cmp",
                "session.compact",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let _ = wait_for_correlation(&mut rx, "r15-b-cmp", "r15_b_cmp").await;
        tokio::time::timeout(Duration::from_secs(1), started)
            .await
            .expect("compact RPC started");

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let ready = {
                    let map = engine.inner.sessions.lock().await;
                    let sess = map.get(sid).unwrap();
                    sess.compacting
                        && sess.compaction_started
                        && !sess.state.usage.compaction_in_progress
                };
                if ready {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("inbound CompactionUpdate(Completed) must clear usage.compaction_in_progress");

        engine
            .handle_envelope(Envelope::new(
                "r15-b-cancel",
                "prompt.cancel",
                now_rfc3339(),
                json!({ "sessionId": sid }),
            ))
            .await;
        let _ = wait_for_correlation(&mut rx, "r15-b-cancel", "r15_b_cancel").await;

        assert_session_recovers_and_accepts_followup(&engine, &mut rx, sid, "post_r15_b_cancel")
            .await;
    }
}
