//! Contract tests verifying `acpd-core` inbound/outbound Hub Protocol v1 envelopes against
//! `spec/hub-protocol-v1.schema.json` and `spec/fixtures/hub_protocol_v1_golden.json`.
//!
//! No code generation: native Rust types stay idiomatic while tests enforce schema and
//! cross-repo golden fixture parity on every `cargo test`.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use acpd_core::acp::JsonRpcFrame;
use acpd_core::engine::{AcpdEngine, AgentTransportFactory, ConnectedTransport, EngineConfig};
use acpd_core::hub::{EngineLaggedEvent, Envelope, NodeKind};
use acpd_core::provider::{load_provider_manifest_str, ProviderManifest};
use acpd_core::transport::JsonRpcPeer;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::Mutex;

mod common;

use common::validate_against_schema;

const HUB_SCHEMA_RAW: &str = include_str!("../../../spec/hub-protocol-v1.schema.json");
const GOLDEN_FIXTURES_RAW: &str =
    include_str!("../../../spec/fixtures/hub_protocol_v1_golden.json");
const AGY_MANIFEST_YAML: &str = include_str!("../../../spec/providers/antigravity.yaml");

fn load_schema_and_golden() -> (Value, BTreeMap<String, Value>) {
    let schema: Value = serde_json::from_str(HUB_SCHEMA_RAW).expect("valid hub schema json");
    let golden_doc: Value =
        serde_json::from_str(GOLDEN_FIXTURES_RAW).expect("valid golden fixtures json");
    let cases = golden_doc["cases"]
        .as_object()
        .expect("golden cases object")
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    (schema, cases)
}

fn is_omittable_default(v: &Value) -> bool {
    match v {
        Value::Null => true,
        Value::Bool(b) => !*b,
        Value::Number(n) => n.as_u64() == Some(0) || n.as_i64() == Some(0),
        Value::Array(a) => a.is_empty(),
        Value::Object(m) => m.is_empty(),
        Value::String(_) => false,
    }
}

fn collect_json_subset_mismatches(
    orig: &Value,
    reencoded: &Value,
    path: &str,
    out: &mut Vec<String>,
) {
    match (orig, reencoded) {
        (Value::Null, _) => {}
        (Value::Object(o_map), Value::Object(r_map)) => {
            for (k, v) in o_map {
                if v.is_null() {
                    continue;
                }
                let child_path = format!("{path}.{k}");
                match r_map.get(k) {
                    Some(rv) => collect_json_subset_mismatches(v, rv, &child_path, out),
                    None if is_omittable_default(v) => {}
                    None => out.push(format!(
                        "{child_path}: non-default field dropped during round-trip (orig={v})"
                    )),
                }
            }
        }
        (Value::Array(o_arr), Value::Array(r_arr)) => {
            if o_arr.len() != r_arr.len() {
                out.push(format!(
                    "{path}: array length drifted ({} -> {})",
                    o_arr.len(),
                    r_arr.len()
                ));
                return;
            }
            for (i, (ov, rv)) in o_arr.iter().zip(r_arr.iter()).enumerate() {
                collect_json_subset_mismatches(ov, rv, &format!("{path}[{i}]"), out);
            }
        }
        (Value::Number(on), Value::Number(rn)) => {
            let eq = on == rn
                || (on.as_f64().is_some()
                    && rn.as_f64().is_some()
                    && (on.as_f64().unwrap() - rn.as_f64().unwrap()).abs() < 1e-9);
            if !eq {
                out.push(format!(
                    "{path}: number mismatch orig={on} vs reencoded={rn}"
                ));
            }
        }
        _ => {
            if orig != reencoded {
                out.push(format!(
                    "{path}: value drifted orig={orig} vs reencoded={reencoded}"
                ));
            }
        }
    }
}

fn roundtrip_typed_payload(msg_type: &str, payload: Value) -> Value {
    use acpd_core::hub::*;

    // Try outbound event/result types first; otherwise decode as InboundCommand.
    match msg_type {
        "session.snapshot" => {
            let typed: CatalogSessionSnapshot =
                serde_json::from_value(payload).expect("decode CatalogSessionSnapshot");
            serde_json::to_value(&typed).expect("encode CatalogSessionSnapshot")
        }
        "session.delta" => {
            let typed: CatalogSessionDelta =
                serde_json::from_value(payload).expect("decode CatalogSessionDelta");
            serde_json::to_value(&typed).expect("encode CatalogSessionDelta")
        }
        "session.entries.page" => {
            let typed: SessionEntriesPageRequest =
                serde_json::from_value(payload).expect("decode SessionEntriesPageRequest");
            serde_json::to_value(&typed).expect("encode SessionEntriesPageRequest")
        }
        "session.entries.page.result" => {
            let typed: SessionEntriesPageResult =
                serde_json::from_value(payload).expect("decode SessionEntriesPageResult");
            serde_json::to_value(&typed).expect("encode SessionEntriesPageResult")
        }
        "session.entry.detail.get" => {
            let typed: SessionEntryDetailGetRequest =
                serde_json::from_value(payload).expect("decode SessionEntryDetailGetRequest");
            serde_json::to_value(&typed).expect("encode SessionEntryDetailGetRequest")
        }
        "session.entry.detail.result" => {
            let typed: SessionEntryDetailResult =
                serde_json::from_value(payload).expect("decode SessionEntryDetailResult");
            serde_json::to_value(&typed).expect("encode SessionEntryDetailResult")
        }
        "node.file.stream.pull" => {
            let typed: NodeFileStreamPullRequest =
                serde_json::from_value(payload).expect("decode NodeFileStreamPullRequest");
            serde_json::to_value(&typed).expect("encode NodeFileStreamPullRequest")
        }
        "approval.requested" => {
            let typed: PaginatedApprovalRequestedEvent =
                serde_json::from_value(payload).expect("decode PaginatedApprovalRequestedEvent");
            serde_json::to_value(&typed).expect("encode PaginatedApprovalRequestedEvent")
        }
        "node.inventory" => {
            let typed: NodeInventory =
                serde_json::from_value(payload).expect("decode NodeInventory");
            serde_json::to_value(&typed).expect("encode NodeInventory")
        }
        "engine.lagged" => {
            let typed: EngineLaggedEvent =
                serde_json::from_value(payload).expect("decode EngineLaggedEvent");
            serde_json::to_value(&typed).expect("encode EngineLaggedEvent")
        }
        "host.hook.invoke" => {
            let typed: HostHookInvokeEvent =
                serde_json::from_value(payload).expect("decode HostHookInvokeEvent");
            serde_json::to_value(&typed).expect("encode HostHookInvokeEvent")
        }
        "orchestration.child_completed" => {
            let typed: ChildCompletedEvent =
                serde_json::from_value(payload).expect("decode ChildCompletedEvent");
            serde_json::to_value(&typed).expect("encode ChildCompletedEvent")
        }
        "session.mainline.reset.result" => {
            let typed: SessionMainlineResetResult =
                serde_json::from_value(payload).expect("decode SessionMainlineResetResult");
            serde_json::to_value(&typed).expect("encode SessionMainlineResetResult")
        }
        "session.branch.disposed" => {
            let typed: SessionBranchDisposedEvent =
                serde_json::from_value(payload).expect("decode SessionBranchDisposedEvent");
            serde_json::to_value(&typed).expect("encode SessionBranchDisposedEvent")
        }
        "session.branch.broadcast.result" => {
            let typed: SessionBranchBroadcastResult =
                serde_json::from_value(payload).expect("decode SessionBranchBroadcastResult");
            serde_json::to_value(&typed).expect("encode SessionBranchBroadcastResult")
        }
        "session.branch.land.result" => {
            let typed: SessionBranchLandResult =
                serde_json::from_value(payload).expect("decode SessionBranchLandResult");
            serde_json::to_value(&typed).expect("encode SessionBranchLandResult")
        }
        "session.branch.land_batch.result" => {
            let typed: SessionBranchLandBatchResult =
                serde_json::from_value(payload).expect("decode SessionBranchLandBatchResult");
            serde_json::to_value(&typed).expect("encode SessionBranchLandBatchResult")
        }
        "session.branch.peek.result" => {
            let typed: CatalogSessionBranchPeekResult =
                serde_json::from_value(payload).expect("decode CatalogSessionBranchPeekResult");
            serde_json::to_value(&typed).expect("encode CatalogSessionBranchPeekResult")
        }
        "session.evicted" => {
            let typed: SessionEvictedEvent =
                serde_json::from_value(payload).expect("decode SessionEvictedEvent");
            serde_json::to_value(&typed).expect("encode SessionEvictedEvent")
        }
        "provider.auth.stderr" => {
            let typed: ProviderAuthStderrEvent =
                serde_json::from_value(payload).expect("decode ProviderAuthStderrEvent");
            serde_json::to_value(&typed).expect("encode ProviderAuthStderrEvent")
        }
        _ => {
            let cmd = InboundCommand::parse(msg_type, payload)
                .unwrap_or_else(|err| panic!("failed to parse inbound `{msg_type}`: {err:?}"));
            match cmd {
                InboundCommand::SessionCreate(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionSubscribe(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionGoalControl(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::PromptSend(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::PromptQueueControl(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::ProviderAuthCancel(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::ProviderQuery(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SendToSession(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::ApprovalDecide(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::NodeFileTransferInit(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::NodeFileTransferChunk(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::NodeFileTransferCommit(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::NodeFileTransferAbort(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionMainlineReset(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionMainlineUndoReset(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionBranchDispose(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionBranchBroadcast(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionBranchFork(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionBranchLand(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionBranchLandBatch(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionBranchCancel(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionBranchPrune(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionBranchPeek(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionBranchSend(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionBranchUpdate(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionBranchRestore(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionSearch(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionCompact(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionBackgroundTaskCancel(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::HostHookResult(r) => serde_json::to_value(&r).unwrap(),
                other => panic!("unhandled golden InboundCommand variant: {other:?}"),
            }
        }
    }
}

#[test]
fn golden_hub_fixtures_validate_and_roundtrip_bidirectionally() {
    let (schema, cases) = load_schema_and_golden();
    assert!(
        cases.len() >= 50,
        "expected >= 50 golden fixtures, got {}",
        cases.len()
    );
    let mut saw_assistant_message = false;
    let mut saw_mcp_servers = false;
    let mut saw_hook_subscriptions = false;
    let mut saw_host_hook_invoke = false;
    let mut saw_child_completed = false;
    let mut saw_child_completion_entry = false;
    let mut saw_bg_task_cancel = false;
    let mut saw_session_evicted = false;
    let mut saw_provider_auth_stderr = false;
    let mut saw_provider_auth_cancel = false;
    let mut saw_provider_query = false;
    let mut saw_goal_control = false;
    let mut saw_queue_control = false;

    let mut mismatches = Vec::new();
    for (name, env_val) in &cases {
        validate_against_schema(&schema, &schema, env_val, name)
            .unwrap_or_else(|err| panic!("golden fixture `{name}` failed schema check: {err}"));

        let mut env: Envelope = serde_json::from_value(env_val.clone())
            .unwrap_or_else(|err| panic!("golden fixture `{name}` failed Envelope decode: {err}"));
        let orig_payload = env.payload.clone();
        let reencoded_payload = roundtrip_typed_payload(&env.message_type, env.payload);

        if name == "session_snapshot_active" {
            let snap: acpd_core::hub::CatalogSessionSnapshot =
                serde_json::from_value(reencoded_payload.clone()).expect("redecode snapshot");
            saw_assistant_message = snap
                .entries
                .iter()
                .any(|e| matches!(e, acpd_core::hub::CatalogEntry::AssistantMessage { .. }));
        }
        if env.message_type == "host.hook.invoke" {
            saw_host_hook_invoke = true;
        }
        if env.message_type == "orchestration.child_completed" {
            saw_child_completed = true;
        }
        if env.message_type == "session.delta" {
            let delta: acpd_core::hub::CatalogSessionDelta =
                serde_json::from_value(reencoded_payload.clone()).expect("redecode delta");
            if delta.ops.iter().any(|op| {
                matches!(
                    op,
                    acpd_core::hub::CatalogDeltaOp::EntryAppend {
                        entry: acpd_core::hub::CatalogEntry::ChildCompletion { .. }
                    }
                )
            }) {
                saw_child_completion_entry = true;
            }
        }
        if env.message_type == "session.background_task.cancel" {
            saw_bg_task_cancel = true;
        }
        if env.message_type == "session.evicted" {
            saw_session_evicted = true;
        }
        if env.message_type == "provider.auth.stderr" {
            saw_provider_auth_stderr = true;
        }
        if env.message_type == "provider.auth.cancel" {
            saw_provider_auth_cancel = true;
        }
        if env.message_type == "provider.query" {
            saw_provider_query = true;
        }
        if env.message_type == "session.goal.control" {
            saw_goal_control = true;
        }
        if env.message_type == "prompt.queue.control" {
            saw_queue_control = true;
        }
        if reencoded_payload
            .get("mcpServers")
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty())
        {
            saw_mcp_servers = true;
        }
        if reencoded_payload
            .get("hookSubscriptions")
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty())
        {
            saw_hook_subscriptions = true;
        }

        collect_json_subset_mismatches(
            &orig_payload,
            &reencoded_payload,
            &format!("{name}.payload"),
            &mut mismatches,
        );

        env.payload = reencoded_payload;
        let reencoded_env = serde_json::to_value(&env).expect("re-encode Envelope");
        if let Err(err) = validate_against_schema(
            &schema,
            &schema,
            &reencoded_env,
            &format!("{name}.roundtrip"),
        ) {
            mismatches.push(format!("schema({name}.roundtrip): {err}"));
        }
    }
    assert!(
        mismatches.is_empty(),
        "golden round-trip mismatches:\n{}",
        mismatches.join("\n")
    );

    assert!(
        saw_assistant_message,
        "golden suite must cover assistant_message in session.snapshot"
    );
    assert!(
        saw_host_hook_invoke,
        "golden suite must cover host.hook.invoke"
    );
    assert!(
        saw_mcp_servers,
        "golden suite must cover mcpServers wire payloads"
    );
    assert!(
        saw_hook_subscriptions,
        "golden suite must cover hookSubscriptions wire payloads"
    );
    assert!(
        saw_child_completed,
        "golden suite must cover orchestration.child_completed"
    );
    assert!(
        saw_child_completion_entry,
        "golden suite must cover TranscriptEntry::ChildCompletion"
    );
    assert!(
        saw_bg_task_cancel,
        "golden suite must cover session.background_task.cancel"
    );
    assert!(
        saw_session_evicted,
        "golden suite must cover session.evicted"
    );
    assert!(
        saw_provider_auth_stderr,
        "golden suite must cover provider.auth.stderr"
    );
    assert!(
        saw_provider_auth_cancel,
        "golden suite must cover provider.auth.cancel"
    );
    assert!(saw_provider_query, "golden suite must cover provider.query");
    assert!(
        saw_goal_control,
        "golden suite must cover session.goal.control"
    );
    assert!(
        saw_queue_control,
        "golden suite must cover prompt.queue.control"
    );

    // Explicit wire default check: omitting `notifyParentOnComplete` must decode as `false`.
    let omitted_default: acpd_core::hub::ChildCompletedEvent = serde_json::from_value(json!({
        "parentSessionId": "sess-parent-1",
        "childSessionId": "sess-child-1",
        "sourceNodeId": "node-worker-1",
        "sourceSessionId": "sess-child-1",
        "status": "completed",
        "summary": "Done.",
        "completedAt": "2026-12-26T01:10:00Z"
    }))
    .expect("decode ChildCompletedEvent with omitted notifyParentOnComplete");
    assert!(!omitted_default.notify_parent_on_complete);
}

struct RecordingMockTransportFactory {
    recorded_prompts: Arc<Mutex<Vec<Value>>>,
}

impl AgentTransportFactory for RecordingMockTransportFactory {
    fn connect<'a>(
        &'a self,
        _manifest: &'a ProviderManifest,
        _working_dir: &'a str,
        _env_overrides: &'a BTreeMap<String, String>,
    ) -> Pin<Box<dyn Future<Output = acpd_core::error::Result<ConnectedTransport>> + Send + 'a>>
    {
        let recorded = Arc::clone(&self.recorded_prompts);
        Box::pin(async move {
            let (client_read, mut agent_write) = tokio::io::duplex(64 * 1024);
            let (mut agent_read, client_write) = tokio::io::duplex(64 * 1024);

            tokio::spawn(async move {
                let mut lines = BufReader::new(&mut agent_read).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let frame: JsonRpcFrame = serde_json::from_str(&line).expect("json-rpc frame");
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
                                "agentCapabilities": {
                                    "loadSession": false,
                                    "promptCapabilities": { "image": true }
                                },
                                "agentInfo": { "name": "mock-agy", "version": "1.0.0" }
                            }
                        }),
                        "session/new" => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "sessionId": "acp-golden-1" }
                        }),
                        "session/prompt" => {
                            if let Some(params) = frame.params.clone() {
                                recorded.lock().await.push(params);
                            }
                            let chunk = json!({
                                "jsonrpc": "2.0",
                                "method": "session/update",
                                "params": {
                                    "sessionId": "acp-golden-1",
                                    "update": {
                                        "sessionUpdate": "agent_message_chunk",
                                        "content": { "type": "text", "text": "Received your screenshot." }
                                    }
                                }
                            });
                            let _ = agent_write.write_all(format!("{chunk}\n").as_bytes()).await;
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "stopReason": "end_turn" }
                            })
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

#[tokio::test]
async fn engine_executes_golden_web_image_prompt_and_emits_schema_valid_envelopes() {
    let (schema, cases) = load_schema_and_golden();
    let manifest = load_provider_manifest_str(AGY_MANIFEST_YAML, "antigravity.yaml")
        .expect("load agy manifest");
    let recorded_prompts = Arc::new(Mutex::new(Vec::new()));
    let factory = Arc::new(RecordingMockTransportFactory {
        recorded_prompts: Arc::clone(&recorded_prompts),
    });

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-desktop-1".to_string(),
            node_name: "Contract Test Desktop".to_string(),
            node_kind: NodeKind::Desktop,
            providers_dir: None,
            manifests: vec![manifest],
            coalesce_window_ms: 1,
            ..EngineConfig::default()
        },
        factory,
    )
    .await
    .expect("create engine");

    let mut rx = engine.subscribe_events();

    // Verify engine-generated node.register, node.inventory, and engine.lagged envelopes conform.
    let reg_val = serde_json::to_value(engine.build_node_register_envelope().await).unwrap();
    validate_against_schema(&schema, &schema, &reg_val, "outbound.node.register")
        .expect("node.register conforms to schema");

    let inv_val = serde_json::to_value(engine.build_node_inventory_envelope().await).unwrap();
    validate_against_schema(&schema, &schema, &inv_val, "outbound.node.inventory")
        .expect("node.inventory conforms to schema");

    let lag_val = serde_json::to_value(EngineLaggedEvent::into_envelope(
        3,
        Some("node-desktop-1".to_string()),
    ))
    .unwrap();
    validate_against_schema(&schema, &schema, &lag_val, "outbound.engine.lagged")
        .expect("engine.lagged conforms to schema");

    // Hydrate the golden session id so the golden prompt.send envelope can target it verbatim.
    engine
        .handle_envelope(Envelope::new(
            "hydrate-1",
            "session.hydrate",
            "2026-12-15T06:00:00Z",
            json!({
                "sessionId": "sess-golden-1",
                "title": "Golden Contract Session",
                "workspacePath": "/repo",
                "agentId": "agy"
            }),
        ))
        .await;

    // Feed the exact golden Web image-only prompt.send envelope verbatim.
    let prompt_env: Envelope =
        serde_json::from_value(cases["prompt_send_web_image_only"].clone()).unwrap();
    engine.handle_envelope(prompt_env).await;

    // Wait for the turn to settle to idle and verify every emitted delta/ack envelope.
    let mut saw_idle = false;
    let mut saw_user_prompt_without_base64 = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            Ok(Ok(ev)) => {
                let ev_val = serde_json::to_value(&ev).unwrap();
                if ev.message_type == "ack" || ev.message_type == "error" {
                    validate_against_schema(&schema, &schema, &ev_val, &ev.message_type)
                        .unwrap_or_else(|e| panic!("outbound `{}` invalid: {e}", ev.message_type));
                }
                if ev.message_type == "session.delta" {
                    if let Some(ops) = ev.payload.get("ops").and_then(Value::as_array) {
                        for op in ops {
                            if op.get("op").and_then(Value::as_str) == Some("entry_append")
                                && op["entry"]["type"] == "user_prompt"
                            {
                                let att = &op["entry"]["attachments"][0];
                                assert_eq!(att["kind"], "image");
                                assert_eq!(att["displayName"], "screenshot.png");
                                assert!(
                                    att.get("bytesBase64").is_none(),
                                    "transcript delta must strip raw bytesBase64"
                                );
                                saw_user_prompt_without_base64 = true;
                            }
                            if op.get("op").and_then(Value::as_str) == Some("status_update")
                                && op.get("status").and_then(Value::as_str) == Some("idle")
                            {
                                saw_idle = true;
                            }
                        }
                    }
                }
                if saw_idle && saw_user_prompt_without_base64 {
                    break;
                }
            }
            _ => break,
        }
    }

    assert!(
        saw_user_prompt_without_base64,
        "must emit user_prompt summary without leaking bytesBase64"
    );
    assert!(saw_idle, "prompt turn must complete and settle to idle");

    // Verify the ACP agent actually received the image ContentBlock!
    let prompts = recorded_prompts.lock().await;
    assert_eq!(prompts.len(), 1);
    let blocks = prompts[0]["prompt"].as_array().expect("ACP prompt blocks");
    assert_eq!(
        blocks.len(),
        1,
        "image-only prompt should not prepend empty text"
    );
    assert_eq!(blocks[0]["type"], "image");
    assert_eq!(blocks[0]["mimeType"], "image/png");
    assert!(blocks[0]["data"]
        .as_str()
        .is_some_and(|s| s.starts_with("iVBORw0KGgo")));

    engine.shutdown().await;
}

#[tokio::test]
async fn cross_turn_bound_quote_prompt_and_summary_conform_to_schema() {
    let (schema, _cases) = load_schema_and_golden();
    let manifest = load_provider_manifest_str(AGY_MANIFEST_YAML, "antigravity.yaml")
        .expect("load agy manifest");
    let recorded_prompts = Arc::new(Mutex::new(Vec::new()));
    let factory = Arc::new(RecordingMockTransportFactory {
        recorded_prompts: Arc::clone(&recorded_prompts),
    });

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-desktop-1".to_string(),
            node_name: "Contract Test Desktop".to_string(),
            node_kind: NodeKind::Desktop,
            providers_dir: None,
            manifests: vec![manifest],
            coalesce_window_ms: 1,
            ..EngineConfig::default()
        },
        factory,
    )
    .await
    .expect("create engine");

    let mut rx = engine.subscribe_events();
    engine
        .handle_envelope(Envelope::new(
            "hydrate-quote-1",
            "session.hydrate",
            "2026-12-15T06:00:00Z",
            json!({
                "sessionId": "sess-quote-contract-1",
                "title": "Cross-Turn Quote Contract",
                "workspacePath": "/repo",
                "agentId": "agy"
            }),
        ))
        .await;

    let inbound = json!({
        "version": 1,
        "id": "prompt-cross-quote-1",
        "type": "prompt.send",
        "timestamp": "2026-12-15T06:00:05Z",
        "nodeId": "node-desktop-1",
        "payload": {
            "sessionId": "sess-quote-contract-1",
            "prompt": "",
            "attachments": [
                {
                    "id": "att-quote-cross-1",
                    "kind": "quote",
                    "displayName": "Turn 1–2",
                    "sourceSessionId": "sess-quote-contract-1",
                    "sourceEntryId": "ent-1",
                    "sourceEntryIds": ["ent-1", "ent-2"],
                    "turnIndex": 1,
                    "endTurnIndex": 2,
                    "agentId": "agy",
                    "quotedText": "First line\n\nSecond line",
                    "comment": "Please check both turns."
                }
            ],
            "dispatchMode": "normal",
            "clientMessageId": "cmid-cross-quote-1"
        }
    });
    validate_against_schema(
        &schema,
        &schema,
        &inbound,
        "inbound.prompt_send_cross_quote",
    )
    .expect("cross-turn quote prompt.send must satisfy schema");

    let env: Envelope = serde_json::from_value(inbound).expect("decode inbound envelope");
    engine.handle_envelope(env).await;

    let mut saw_valid_user_prompt = false;
    let mut saw_idle = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            Ok(Ok(ev)) => {
                if ev.message_type == "session.delta" {
                    if let Some(ops) = ev.payload.get("ops").and_then(Value::as_array) {
                        for op in ops {
                            if op.get("op").and_then(Value::as_str) == Some("entry_append")
                                && op["entry"]["type"] == "user_prompt"
                            {
                                validate_against_schema(
                                    &schema,
                                    &schema["$defs"]["UserPromptEntry"],
                                    &op["entry"],
                                    "outbound.user_prompt",
                                )
                                .expect(
                                    "emitted UserPromptEntry with bound quote must satisfy schema",
                                );
                                let att = &op["entry"]["attachments"][0];
                                assert_eq!(att["sourceEntryId"], "ent-1");
                                assert_eq!(att["sourceEntryIds"], json!(["ent-1", "ent-2"]));
                                assert_eq!(att["turnIndex"], 1);
                                assert_eq!(att["endTurnIndex"], 2);
                                assert_eq!(att["comment"], "Please check both turns.");
                                saw_valid_user_prompt = true;
                            }
                            if op.get("op").and_then(Value::as_str) == Some("status_update")
                                && op.get("status").and_then(Value::as_str) == Some("idle")
                            {
                                saw_idle = true;
                            }
                        }
                    }
                }
                if saw_valid_user_prompt && saw_idle {
                    break;
                }
            }
            _ => break,
        }
    }

    assert!(
        saw_valid_user_prompt,
        "must emit schema-valid user_prompt summary"
    );
    assert!(saw_idle, "prompt turn must settle to idle");

    let prompts = recorded_prompts.lock().await;
    assert_eq!(prompts.len(), 1);
    let text = prompts[0]["prompt"][0]["text"]
        .as_str()
        .expect("formatted quote prompt text");
    assert!(text.contains("entry_ids=\"ent-1,ent-2\""), "got: {text}");
    assert!(text.contains("turns=\"1-2\""), "got: {text}");
    assert!(
        text.contains("Comment: Please check both turns."),
        "got: {text}"
    );

    engine.shutdown().await;
}

#[test]
fn tool_call_raw_input_satisfies_schema_and_enforces_4kib_memory_bound() {
    use acpd_core::acp::{ParsedSessionUpdate, ToolCallStatus};
    use acpd_core::hub::{
        bound_tool_raw_input, TranscriptDeltaOp, TranscriptEntry, MAX_TOOL_RAW_INPUT_BYTES,
    };
    use acpd_core::reducer::SessionState;

    let (schema, _) = load_schema_and_golden();
    let mut state = SessionState::new(
        "sess-raw-bound",
        Some("dev_desktop_1".to_string()),
        None,
        "/repo",
        "agy",
        "Bounded RawInput Test",
        "2026-12-26T00:00:00Z",
    );

    // 1. Compact AGY call_mcp_tool wrapper passes verbatim & satisfies hub-protocol-v1.schema.json.
    let mcp_input = json!({
        "ServerName": "polyglot_app",
        "ToolName": "polyglot_read_session",
        "Arguments": { "id": "session-abc123456789", "nodeId": "dev_desktop_1", "tailTurns": 8 }
    });
    let ops = state.apply_update(
        &ParsedSessionUpdate::ToolCall {
            tool_call_id: "tc_mcp_read".to_string(),
            title: "call_mcp_tool".to_string(),
            kind: Some("execute".to_string()),
            status: ToolCallStatus::Completed,
            locations: vec![],
            content: vec![],
            raw_input: Some(mcp_input.clone()),
            raw_output: Some(json!(
                "The output was large and was saved to: file:///tmp/out.txt"
            )),
            is_background_meta: false,
            subagent_id: None,
        },
        "2026-12-26T00:00:01Z",
    );
    let TranscriptDeltaOp::EntryAppend { entry } = &ops[0] else {
        panic!("expected EntryAppend");
    };
    let encoded = serde_json::to_value(entry).expect("serialize ToolCallEntry");
    validate_against_schema(
        &schema,
        &schema["$defs"]["ToolCallEntry"],
        &encoded,
        "tc.mcp",
    )
    .expect("ToolCallEntry with rawInput must satisfy schema");
    assert_eq!(encoded["rawInput"], mcp_input);

    // 2. Oversized write_file (UTF-8) & polyglot_send_to_session stay <= 4 KiB while keeping keys.
    let huge_write =
        json!({ "Path": "/repo/lib/big.dart", "Overwrite": true, "Content": "哈".repeat(40_000) });
    let huge_send = json!({
        "ServerName": "polyglot_app",
        "ToolName": "polyglot_send_to_session",
        "Arguments": { "id": "session-target-99", "nodeId": "dev_desktop_1", "title": "Worker", "prompt": "x".repeat(20_000) }
    });
    for (id, title, payload) in [
        ("tc_write", "write_file", huge_write.clone()),
        ("tc_send", "call_mcp_tool", huge_send),
    ] {
        let emit = state.apply_update(
            &ParsedSessionUpdate::ToolCall {
                tool_call_id: id.to_string(),
                title: title.to_string(),
                kind: Some("execute".to_string()),
                status: ToolCallStatus::InProgress,
                locations: vec![],
                content: vec![],
                raw_input: Some(payload),
                raw_output: None,
                is_background_meta: false,
                subagent_id: None,
            },
            "2026-12-26T00:00:02Z",
        );
        let TranscriptDeltaOp::EntryAppend {
            entry: TranscriptEntry::ToolCall { raw_input, .. },
        } = &emit[0]
        else {
            panic!("expected ToolCall EntryAppend");
        };
        let bounded = raw_input.as_ref().expect("bounded rawInput retained");
        assert!(serde_json::to_vec(bounded).unwrap().len() <= MAX_TOOL_RAW_INPUT_BYTES);
        if id == "tc_write" {
            assert_eq!(bounded["Path"], "/repo/lib/big.dart");
            assert_eq!(bounded["Overwrite"], true);
            assert!(bounded["Content"].as_str().unwrap().ends_with('…'));
        } else {
            assert_eq!(bounded["ServerName"], "polyglot_app");
            assert_eq!(bounded["ToolName"], "polyglot_send_to_session");
            assert_eq!(bounded["Arguments"]["id"], "session-target-99");
            assert_eq!(bounded["Arguments"]["nodeId"], "dev_desktop_1");
            assert_eq!(bounded["Arguments"]["title"], "Worker");
            assert!(bounded["Arguments"]["prompt"]
                .as_str()
                .unwrap()
                .ends_with('…'));
        }
    }

    let check_cap = |v: &Value| {
        assert!(serde_json::to_vec(v).unwrap().len() <= MAX_TOOL_RAW_INPUT_BYTES);
    };

    // 3. ToolCallPatch, adversarial wide object, and legacy hydrate all stay <= 4 KiB.
    let patch_ops = state.apply_update(
        &ParsedSessionUpdate::ToolCallUpdate {
            tool_call_id: "tc_write".into(),
            title: None,
            kind: None,
            status: Some(ToolCallStatus::Completed),
            locations: None,
            content: None,
            raw_input: Some(huge_write.clone()),
            raw_output: None,
            terminal_meta_id: None,
            terminal_output_delta: None,
            terminal_exit_code: None,
            is_background_meta: false,
            subagent_id: None,
        },
        "2026-12-26T00:00:03Z",
    );
    let patch_json = serde_json::to_value(&patch_ops[0]).expect("serialize ToolCallPatch");
    validate_against_schema(
        &schema,
        &schema["$defs"]["TranscriptDeltaOp"],
        &patch_json,
        "delta",
    )
    .expect("ToolCallPatch with bounded rawInput must satisfy schema");
    check_cap(&patch_json["rawInput"]);

    let wide = (0..80)
        .map(|i| (format!("f_{i:03}"), json!("z".repeat(400))))
        .collect();
    if let Some(bounded_wide) = bound_tool_raw_input(Some(&Value::Object(wide))) {
        check_cap(&bounded_wide);
    }

    let mut legacy = entry.clone();
    if let TranscriptEntry::ToolCall { raw_input, .. } = &mut legacy {
        *raw_input = Some(huge_write);
    }
    state.entries.push(legacy);
    state.sync_entry_counter_from_hydrated();
    if let Some(TranscriptEntry::ToolCall { raw_input, .. }) = state.entries.last() {
        check_cap(raw_input.as_ref().expect("sanitized"));
    }
}

const GROK_MANIFEST_YAML: &str = include_str!("../../../spec/providers/grok.yaml");

struct GrokProbeMockTransportFactory {
    stderr_lines: Vec<String>,
    fail_extension_rpc: bool,
}

impl AgentTransportFactory for GrokProbeMockTransportFactory {
    fn connect<'a>(
        &'a self,
        _manifest: &'a ProviderManifest,
        _working_dir: &'a str,
        _env_overrides: &'a BTreeMap<String, String>,
    ) -> Pin<Box<dyn Future<Output = acpd_core::error::Result<ConnectedTransport>> + Send + 'a>>
    {
        let stderr_lines = self.stderr_lines.clone();
        let fail_extension_rpc = self.fail_extension_rpc;
        Box::pin(async move {
            let (client_read, mut agent_write) = tokio::io::duplex(64 * 1024);
            let (mut agent_read, client_write) = tokio::io::duplex(64 * 1024);
            let (stderr_tx, stderr_rx) = tokio::sync::mpsc::channel(16);
            for line in stderr_lines {
                let _ = stderr_tx.send(line).await;
            }
            drop(stderr_tx);

            tokio::spawn(async move {
                let mut lines = BufReader::new(&mut agent_read).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let frame: JsonRpcFrame = serde_json::from_str(&line).expect("json-rpc frame");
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
                                "agentCapabilities": {},
                                "agentInfo": { "name": "mock-grok", "version": "1.0.0" }
                            }
                        }),
                        "session/new" => {
                            let alias_notif = json!({
                                "jsonrpc": "2.0",
                                "method": "_x.ai/session/update",
                                "params": {
                                    "sessionId": "acp-grok-1",
                                    "update": {
                                        "sessionUpdate": "available_commands_update",
                                        "availableCommands": [
                                            { "name": "billing", "description": "Inspect Grok usage" }
                                        ]
                                    }
                                }
                            });
                            let _ = agent_write
                                .write_all(format!("{alias_notif}\n").as_bytes())
                                .await;
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "sessionId": "acp-grok-1",
                                    "_meta": {
                                        "tier": { "name": "SuperGrok" }
                                    }
                                }
                            })
                        }
                        "_x.ai/billing" if fail_extension_rpc => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {
                                "code": -32603,
                                "message": "Missing required field authorityNodeId"
                            }
                        }),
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
                stderr: Some(stderr_rx),
            })
        })
    }
}

#[tokio::test]
async fn provider_probe_collects_grok_aliased_session_update_commands() {
    let manifest =
        load_provider_manifest_str(GROK_MANIFEST_YAML, "grok.yaml").expect("load grok manifest");
    let factory = Arc::new(GrokProbeMockTransportFactory {
        stderr_lines: Vec::new(),
        fail_extension_rpc: false,
    });
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-grok-probe".to_string(),
            node_name: "Grok Probe Test".to_string(),
            node_kind: NodeKind::Desktop,
            providers_dir: None,
            manifests: vec![manifest],
            coalesce_window_ms: 1,
            ..EngineConfig::default()
        },
        factory,
    )
    .await
    .expect("create engine");

    let mut rx = engine.subscribe_events();
    engine
        .handle_envelope(Envelope::new(
            "probe-grok-1",
            "provider.probe",
            "2026-12-28T04:35:00Z",
            json!({
                "providerId": "grok",
                "workingDirectory": "/repo",
                "includeSessionProbe": true,
                "includeModelConfigProbe": false
            }),
        ))
        .await;

    let mut probed_ack = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Ok(ev)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            if ev.correlation_id.as_deref() == Some("probe-grok-1") && ev.message_type == "ack" {
                probed_ack = Some(ev);
                break;
            }
        }
    }

    let ack = probed_ack.expect("must receive provider.probe ack");
    assert_eq!(ack.payload["tierName"], "SuperGrok");
    let commands = ack.payload["commands"].as_array().expect("commands array");
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0]["name"], "billing");

    engine.shutdown().await;
}

#[tokio::test]
async fn provider_query_uses_manifest_stderr_auth_without_false_positive_on_authority_node_id() {
    let manifest =
        load_provider_manifest_str(GROK_MANIFEST_YAML, "grok.yaml").expect("load grok manifest");

    // 1. Benign stderr mentioning `authorityNodeId` must NOT map to `auth_required`.
    let benign_engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-query-benign".to_string(),
            node_name: "Query Benign".to_string(),
            node_kind: NodeKind::Desktop,
            providers_dir: None,
            manifests: vec![manifest.clone()],
            ..EngineConfig::default()
        },
        Arc::new(GrokProbeMockTransportFactory {
            stderr_lines: vec!["WARN authorityNodeId missing in local cache".to_string()],
            fail_extension_rpc: true,
        }),
    )
    .await
    .expect("create benign engine");
    let mut rx_benign = benign_engine.subscribe_events();
    benign_engine
        .handle_envelope(Envelope::new(
            "query-benign-1",
            "provider.query",
            "2026-12-28T04:36:00Z",
            json!({
                "providerId": "grok",
                "extensionMethods": ["_x.ai/billing"]
            }),
        ))
        .await;
    let mut benign_err = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Ok(ev)) = tokio::time::timeout(Duration::from_millis(500), rx_benign.recv()).await
        {
            if ev.correlation_id.as_deref() == Some("query-benign-1") && ev.message_type == "error"
            {
                benign_err = Some(ev);
                break;
            }
        }
    }
    assert_eq!(
        benign_err.expect("benign query error").payload["code"],
        "provider_query_failed"
    );
    benign_engine.shutdown().await;

    // 2. Real auth stderr (`401 Unauthorized`) maps to `auth_required` via ProviderManifest.
    let auth_engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-query-auth".to_string(),
            node_name: "Query Auth".to_string(),
            node_kind: NodeKind::Desktop,
            providers_dir: None,
            manifests: vec![manifest],
            ..EngineConfig::default()
        },
        Arc::new(GrokProbeMockTransportFactory {
            stderr_lines: vec!["HTTP 401 Unauthorized: API key expired".to_string()],
            fail_extension_rpc: true,
        }),
    )
    .await
    .expect("create auth engine");
    let mut rx_auth = auth_engine.subscribe_events();
    auth_engine
        .handle_envelope(Envelope::new(
            "query-auth-1",
            "provider.query",
            "2026-12-28T04:36:05Z",
            json!({
                "providerId": "grok",
                "extensionMethods": ["_x.ai/billing"]
            }),
        ))
        .await;
    let mut auth_err = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Ok(ev)) = tokio::time::timeout(Duration::from_millis(500), rx_auth.recv()).await {
            if ev.correlation_id.as_deref() == Some("query-auth-1") && ev.message_type == "error" {
                auth_err = Some(ev);
                break;
            }
        }
    }
    assert_eq!(
        auth_err.expect("auth query error").payload["code"],
        "auth_required"
    );
    auth_engine.shutdown().await;
}

#[test]
fn closed_protocol_enums_roundtrip_and_reject_unknown_values() {
    use acpd_core::hub::{
        FileTransferDirection, FileTransferTargetScope, FileTransferTransport, GoalControlAction,
        NodeFileTransferInitRequest, PromptQueueControlAction, PromptQueueControlRequest,
        SessionGoalControlRequest,
    };

    let goal: SessionGoalControlRequest = serde_json::from_value(json!({
        "sessionId": "s1",
        "action": "pause"
    }))
    .expect("decode valid GoalControlAction");
    assert_eq!(goal.action, GoalControlAction::Pause);
    assert_eq!(serde_json::to_value(&goal).unwrap()["action"], "pause");
    assert!(serde_json::from_value::<SessionGoalControlRequest>(json!({
        "sessionId": "s1",
        "action": "destroy"
    }))
    .is_err());

    let queue: PromptQueueControlRequest = serde_json::from_value(json!({
        "sessionId": "s1",
        "action": "resume"
    }))
    .expect("decode valid PromptQueueControlAction");
    assert_eq!(queue.action, PromptQueueControlAction::Resume);
    assert_eq!(serde_json::to_value(&queue).unwrap()["action"], "resume");
    assert!(serde_json::from_value::<PromptQueueControlRequest>(json!({
        "sessionId": "s1",
        "action": "send_now"
    }))
    .is_err());

    let xfer: NodeFileTransferInitRequest = serde_json::from_value(json!({
        "transferId": "tx1",
        "filename": "a.txt",
        "byteSize": 5,
        "direction": "upload",
        "targetScope": "workspace",
        "preferredTransport": "relay_chunked"
    }))
    .expect("decode valid NodeFileTransferInitRequest enums");
    assert_eq!(xfer.direction, Some(FileTransferDirection::Upload));
    assert_eq!(xfer.target_scope, Some(FileTransferTargetScope::Workspace));
    assert_eq!(
        xfer.preferred_transport,
        Some(FileTransferTransport::RelayChunked)
    );
    let xfer_val = serde_json::to_value(&xfer).unwrap();
    assert_eq!(xfer_val["direction"], "upload");
    assert_eq!(xfer_val["targetScope"], "workspace");
    assert_eq!(xfer_val["preferredTransport"], "relay_chunked");

    for bad_payload in [
        json!({"transferId": "tx1", "filename": "a.txt", "byteSize": 5, "direction": "download"}),
        json!({"transferId": "tx1", "filename": "a.txt", "byteSize": 5, "targetScope": "root"}),
        json!({"transferId": "tx1", "filename": "a.txt", "byteSize": 5, "preferredTransport": "s3_direct"}),
    ] {
        assert!(
            serde_json::from_value::<NodeFileTransferInitRequest>(bad_payload).is_err(),
            "unknown closed enum variant must be rejected"
        );
    }
}

#[test]
fn node_inventory_agents_roundtrips_omitted_empty_and_populated_against_schema() {
    use acpd_core::hub::NodeInventory;

    let (schema, _) = load_schema_and_golden();

    // Case 1: JSON without `"agents"` (unchanged incremental inventory).
    let omitted_json = json!({
        "nodeId": "node-desktop-1",
        "projects": [],
        "sessions": []
    });
    let decoded_omitted: NodeInventory =
        serde_json::from_value(omitted_json).expect("decode NodeInventory without agents");
    assert_eq!(
        decoded_omitted.agents, None,
        "omitted \"agents\" must deserialize to None"
    );
    let encoded_omitted = serde_json::to_value(&decoded_omitted).expect("encode omitted");
    assert!(
        !encoded_omitted
            .as_object()
            .expect("object")
            .contains_key("agents"),
        "omitted agents must stay omitted on re-encode: {encoded_omitted}"
    );
    let env_omitted = serde_json::to_value(Envelope::new(
        "inv-omitted-1",
        "node.inventory",
        "2026-12-29T00:00:00Z",
        encoded_omitted,
    ))
    .unwrap();
    validate_against_schema(&schema, &schema, &env_omitted, "node.inventory.omitted")
        .expect("omitted agents inventory conforms to schema");

    // Case 2: JSON with explicit `"agents": []` (all providers removed).
    let empty_json = json!({
        "nodeId": "node-desktop-1",
        "projects": [],
        "sessions": [],
        "agents": []
    });
    let decoded_empty: NodeInventory =
        serde_json::from_value(empty_json).expect("decode NodeInventory with empty agents");
    assert_eq!(
        decoded_empty.agents,
        Some(Vec::new()),
        "explicit \"agents\": [] must deserialize to Some(vec![])"
    );
    let encoded_empty = serde_json::to_value(&decoded_empty).expect("encode empty");
    assert_eq!(
        encoded_empty.as_object().expect("object").get("agents"),
        Some(&json!([])),
        "explicit empty agents must serialize as \"agents\": []: {encoded_empty}"
    );
    let env_empty = serde_json::to_value(Envelope::new(
        "inv-empty-1",
        "node.inventory",
        "2026-12-29T00:00:00Z",
        encoded_empty,
    ))
    .unwrap();
    validate_against_schema(&schema, &schema, &env_empty, "node.inventory.empty")
        .expect("explicit empty agents inventory conforms to schema");

    // Case 3: JSON with populated `"agents": [...]`.
    let populated_json = json!({
        "nodeId": "node-desktop-1",
        "projects": [],
        "sessions": [],
        "agents": [
            {
                "id": "agy",
                "name": "Antigravity",
                "providerKind": "antigravity",
                "isBuiltIn": true,
                "installed": true,
                "authStatus": "signed_in",
                "supportsSubscriptionQuota": false,
                "supportsNativeSteer": false,
                "nativeAutoCompactSupportsPercent": false
            }
        ]
    });
    let decoded_populated: NodeInventory =
        serde_json::from_value(populated_json).expect("decode NodeInventory with agents");
    assert_eq!(
        decoded_populated.agents.as_ref().map(Vec::len),
        Some(1),
        "populated \"agents\" must deserialize to Some(vec![...])"
    );
    assert_eq!(decoded_populated.agents.as_ref().unwrap()[0].id, "agy");
    let encoded_populated = serde_json::to_value(&decoded_populated).expect("encode populated");
    assert_eq!(
        encoded_populated
            .as_object()
            .expect("object")
            .get("agents")
            .and_then(Value::as_array)
            .map(Vec::len),
        Some(1),
        "populated agents must round-trip intact: {encoded_populated}"
    );
    let env_populated = serde_json::to_value(Envelope::new(
        "inv-populated-1",
        "node.inventory",
        "2026-12-29T00:00:00Z",
        encoded_populated,
    ))
    .unwrap();
    validate_against_schema(&schema, &schema, &env_populated, "node.inventory.populated")
        .expect("populated agents inventory conforms to schema");
}

#[test]
fn catalog_schema_strictly_rejects_legacy_heavy_and_incomplete_frames() {
    let (schema, cases) = load_schema_and_golden();

    // 1. Legacy heavy fields on ToolCallCatalogEntry (`rawInput`, `rawOutput`, `content`) MUST be rejected.
    for forbidden in ["rawInput", "rawOutput", "content", "locations"] {
        let mut snap = cases["session_snapshot_active"].clone();
        snap["payload"]["entries"][2]
            .as_object_mut()
            .unwrap()
            .insert(forbidden.to_string(), json!("forbidden"));
        assert!(
            validate_against_schema(&schema, &schema, &snap, forbidden).is_err(),
            "ToolCallCatalogEntry must reject legacy heavy field `{forbidden}`"
        );
    }

    // 2. Legacy `text` on ThoughtCatalogEntry MUST be rejected.
    let mut thought_with_text = cases["session_snapshot_active"].clone();
    thought_with_text["payload"]["entries"][1]["text"] = json!("leaked thought");
    assert!(
        validate_against_schema(&schema, &schema, &thought_with_text, "thought.text").is_err(),
        "ThoughtCatalogEntry must reject raw `text`"
    );

    // 3. Missing required catalog fields (`detailTag`, `hasMoreBefore`, `pendingApprovalIds`) MUST be rejected.
    let mut missing_detail_tag = cases["session_snapshot_active"].clone();
    missing_detail_tag["payload"]["entries"][2]
        .as_object_mut()
        .unwrap()
        .remove("detailTag");
    assert!(
        validate_against_schema(&schema, &schema, &missing_detail_tag, "missing.detailTag")
            .is_err(),
        "ToolCallCatalogEntry missing detailTag must be rejected"
    );

    let mut missing_snap_cursor = cases["session_snapshot_active"].clone();
    missing_snap_cursor["payload"]
        .as_object_mut()
        .unwrap()
        .remove("hasMoreBefore");
    assert!(
        validate_against_schema(
            &schema,
            &schema,
            &missing_snap_cursor,
            "missing.hasMoreBefore"
        )
        .is_err(),
        "CatalogSessionSnapshot missing hasMoreBefore must be rejected"
    );

    // 4. Legacy `consolidatedDiffs` or inline `pendingApproval` on SessionSnapshot MUST be rejected.
    for forbidden in ["consolidatedDiffs", "pendingApproval"] {
        let mut bad_snap = cases["session_snapshot_active"].clone();
        bad_snap["payload"]
            .as_object_mut()
            .unwrap()
            .insert(forbidden.to_string(), json!([]));
        assert!(
            validate_against_schema(&schema, &schema, &bad_snap, forbidden).is_err(),
            "CatalogSessionSnapshot must reject `{forbidden}`"
        );
    }

    // 5. `text_append` with `field: "stdout"` or `"stderr"` MUST be rejected on catalog wire.
    for forbidden_field in ["stdout", "stderr"] {
        let bad_delta = json!({
            "version": 1,
            "id": "neg-delta-1",
            "type": "session.delta",
            "timestamp": "2026-12-30T10:00:00Z",
            "nodeId": "node-desktop-1",
            "payload": {
                "sessionId": "sess-golden-1",
                "seq": 99,
                "ops": [{
                    "op": "text_append",
                    "entryId": "ent-sh-1",
                    "field": forbidden_field,
                    "delta": "chunk"
                }]
            }
        });
        assert!(
            validate_against_schema(&schema, &schema, &bad_delta, forbidden_field).is_err(),
            "CatalogDeltaOp.text_append must reject field `{forbidden_field}`"
        );
    }

    // 6. Legacy `tool_call_patch` carrying `rawOutput` MUST be rejected.
    let mut bad_patch = cases["session_delta_settlement"].clone();
    bad_patch["payload"]["ops"][1]["rawOutput"] = json!("leaked");
    assert!(
        validate_against_schema(&schema, &schema, &bad_patch, "patch.rawOutput").is_err(),
        "CatalogDeltaOp.tool_call_patch must reject rawOutput"
    );

    // 7. Wire `queuedPrompts` attachment carrying `bytesBase64` MUST be rejected.
    let mut bad_queue = cases["session_delta_queue_replace"].clone();
    bad_queue["payload"]["ops"][0]["queuedPrompts"][0]["attachments"] = json!([{
        "kind": "image",
        "displayName": "pic.png",
        "bytesBase64": "AAAA"
    }]);
    assert!(
        validate_against_schema(&schema, &schema, &bad_queue, "queue.bytesBase64").is_err(),
        "CatalogQueuedPromptItem attachment must reject bytesBase64"
    );

    // 8. Unpaginated legacy `approval.requested` carrying raw `toolCall` MUST be rejected.
    let bad_approval = json!({
        "version": 1,
        "id": "neg-apr-1",
        "type": "approval.requested",
        "timestamp": "2026-12-30T10:00:00Z",
        "nodeId": "node-desktop-1",
        "payload": {
            "approvalId": "apr-legacy",
            "sessionId": "sess-golden-1",
            "kind": "permission",
            "receivedAt": "2026-12-30T10:00:00Z",
            "permission": {
                "toolCall": { "title": "legacy" },
                "options": []
            }
        }
    });
    assert!(
        validate_against_schema(&schema, &schema, &bad_approval, "approval.legacy").is_err(),
        "approval.requested must reject unpaginated legacy permission payload"
    );
}

#[test]
fn elicitation_and_grok_questions_align_with_pending_question_schema() {
    use acpd_core::acp::ElicitationRequest;
    use acpd_core::hub::{ApprovalKind, PaginatedApprovalRequestedEvent, PendingQuestionPayload};
    use acpd_core::providers::grok::{normalize_grok_ask_user_question, GrokAskUserQuestionParams};

    let (schema, _) = load_schema_and_golden();

    // 1. Standard ACP elicitation/create (form mode).
    let elicit = ElicitationRequest {
        mode: "form".to_string(),
        message: "Configure release channel".to_string(),
        session_id: Some("acp-1".to_string()),
        tool_call_id: Some("tc-q1".to_string()),
        elicitation_id: Some("elicit-form-1".to_string()),
        requested_schema: Some(json!({
            "type": "object",
            "properties": {
                "channel": {
                    "type": "string",
                    "title": "Release channel",
                    "description": "Channel",
                    "oneOf": [
                        { "const": "canary", "title": "Canary" },
                        { "const": "stable", "title": "Stable" }
                    ]
                },
                "dry_run": {
                    "type": "boolean",
                    "title": "Dry run only?"
                }
            }
        })),
        url: None,
        meta: None,
    };
    let q_form = PendingQuestionPayload::from_elicitation(&elicit, "apr-fallback");
    assert_eq!(q_form.id, "elicit-form-1");
    assert_eq!(q_form.questions.len(), 2);

    let env_form = serde_json::to_value(Envelope::new(
        "q-form-1",
        "approval.requested",
        "2026-12-30T10:00:00Z",
        PaginatedApprovalRequestedEvent {
            approval_id: "apr-q-form".to_string(),
            node_id: Some("node-1".to_string()),
            session_id: "sess-1".to_string(),
            branch_id: None,
            kind: ApprovalKind::Question,
            received_at: "2026-12-30T10:00:00Z".to_string(),
            expires_at: None,
            permission: None,
            question: Some(q_form),
            cross_session_dispatch: None,
        },
    ))
    .unwrap();
    validate_against_schema(&schema, &schema, &env_form, "approval.question.form")
        .expect("aligned form PendingQuestionPayload must conform to schema");

    // 2. Grok _x.ai/ask_user_question preserves exact question text as item.id for answer round-trip.
    let grok_params = GrokAskUserQuestionParams {
        session_id: Some("acp-grok-1".to_string()),
        tool_call_id: Some("tc-grok-q1".to_string()),
        questions: vec![json!({
            "question": "Which runtime should be benchmarked?",
            "header": "Runtime",
            "multiSelect": true,
            "options": [
                { "label": "Rust", "description": "Native daemon" },
                { "label": "Go", "description": "Relay hub" }
            ]
        })],
    };
    let (grok_elicit, keys) = normalize_grok_ask_user_question(&grok_params);
    let q_grok = PendingQuestionPayload::from_elicitation(&grok_elicit, "apr-grok-q");
    assert_eq!(q_grok.questions.len(), 1);
    assert_eq!(q_grok.questions[0].id, keys[0]);
    assert!(q_grok.questions[0].is_multi_select);
    assert_eq!(q_grok.questions[0].options.len(), 2);

    let env_grok = serde_json::to_value(Envelope::new(
        "q-grok-1",
        "approval.requested",
        "2026-12-30T10:00:00Z",
        PaginatedApprovalRequestedEvent {
            approval_id: "apr-grok-q".to_string(),
            node_id: Some("node-1".to_string()),
            session_id: "sess-1".to_string(),
            branch_id: None,
            kind: ApprovalKind::Question,
            received_at: "2026-12-30T10:00:00Z".to_string(),
            expires_at: None,
            permission: None,
            question: Some(q_grok),
            cross_session_dispatch: None,
        },
    ))
    .unwrap();
    validate_against_schema(&schema, &schema, &env_grok, "approval.question.grok")
        .expect("aligned Grok PendingQuestionPayload must conform to schema");

    // 3. Codex `_meta.codex.role == "user_note"`, `_other` / `_note` companion properties,
    // `_meta.codex.isSecret`, and `"None of the above"` sentinel preserve parent ownership
    // on wire conversion while in-process ApprovalRequestedEvent keeps raw ElicitationRequest JSON.
    let codex_elicit = ElicitationRequest {
        mode: "form".to_string(),
        message: "Select deployment target".to_string(),
        session_id: Some("acp-codex-1".to_string()),
        tool_call_id: Some("tc-codex-q1".to_string()),
        elicitation_id: Some("elicit-codex-1".to_string()),
        requested_schema: Some(json!({
            "type": "object",
            "properties": {
                "target": {
                    "type": "string",
                    "title": "Target cluster",
                    "_meta": { "codex": { "isOther": true } },
                    "oneOf": [
                        { "const": "staging", "title": "Staging" },
                        { "const": "None of the above", "title": "None of the above" }
                    ]
                },
                "custom_note_key": {
                    "type": "string",
                    "title": "Additional notes",
                    "_meta": { "codex": { "role": "user_note", "questionId": "target" } }
                },
                "region": {
                    "type": "string",
                    "title": "Region",
                    "enum": ["us-east", "eu-west"]
                },
                "region_other": {
                    "type": "string",
                    "title": "Other region"
                },
                "api_token": {
                    "type": "string",
                    "title": "Token",
                    "_meta": { "codex": { "isSecret": true } }
                }
            }
        })),
        url: None,
        meta: None,
    };

    // In-process FFI event retains raw ElicitationRequest JSON untouched (`ADR 0007 §2.2`).
    let in_process_event = acpd_core::hub::ApprovalRequestedEvent {
        approval_id: "apr-codex-1".to_string(),
        node_id: Some("node-1".to_string()),
        session_id: "sess-1".to_string(),
        branch_id: None,
        kind: ApprovalKind::Question,
        received_at: "2026-12-30T10:00:00Z".to_string(),
        expires_at: None,
        permission: None,
        question: serde_json::to_value(&codex_elicit).ok(),
    };
    assert!(
        in_process_event
            .question
            .as_ref()
            .and_then(|v| v.get("requestedSchema"))
            .is_some(),
        "in-process ApprovalRequestedEvent.question must preserve raw requestedSchema for FFI hosts"
    );

    // Wire boundary projects into canonical PendingQuestionPayload with preserved companion bindings.
    let mut projector = acpd_core::catalog_pager::CatalogProjectionState::with_boot_id("boot-q");
    let shell = acpd_core::catalog_pager::EnvelopeShell {
        id: "q-codex-wire-1".to_string(),
        message_type: "approval.requested".to_string(),
        timestamp: "2026-12-30T10:00:00Z".to_string(),
        node_id: Some("node-1".to_string()),
        correlation_id: None,
    };
    let wire_event = projector
        .build_paginated_approval_requested(&in_process_event, &shell)
        .expect("project question approval at wire boundary");
    let wire_q = wire_event.question.as_ref().expect("wire question payload");
    assert_eq!(
        wire_q.questions.len(),
        3,
        "companion note/other properties must fold into parent questions, not become standalone items"
    );
    let target_q = wire_q
        .questions
        .iter()
        .find(|q| q.id == "target")
        .expect("target question");
    assert_eq!(target_q.note_field_id.as_deref(), Some("custom_note_key"));
    assert_eq!(
        target_q.other_sentinel_value.as_deref(),
        Some("None of the above")
    );
    assert_eq!(
        target_q.options.len(),
        1,
        "synthetic None of the above sentinel must be folded out of selectable options"
    );
    let region_q = wire_q
        .questions
        .iter()
        .find(|q| q.id == "region")
        .expect("region question");
    assert_eq!(region_q.note_field_id.as_deref(), Some("region_other"));
    let token_q = wire_q
        .questions
        .iter()
        .find(|q| q.id == "api_token")
        .expect("api_token question");
    assert!(token_q.is_secret);

    let env_codex = serde_json::to_value(shell.wrap(&wire_event)).unwrap();
    validate_against_schema(&schema, &schema, &env_codex, "approval.question.codex")
        .expect("wire PendingQuestionPayload with companion noteFieldId must conform to schema");
}

#[test]
fn detail_page_tool_output_distinguishes_content_text_and_raw_output_origin() {
    use acpd_core::acp::{ContentBlock, ToolCallContent, ToolCallStatus};
    use acpd_core::catalog_pager::{DetailSourceRef, EnvelopeShell};
    use acpd_core::hub::{DetailPageItem, DetailTarget, ToolOutputOrigin, TranscriptEntry};

    let (schema, _) = load_schema_and_golden();
    let entry = TranscriptEntry::ToolCall {
        id: "tc-origin-1".to_string(),
        timestamp: "2026-12-30T10:00:00Z".to_string(),
        tool_call_id: "call-origin-1".to_string(),
        title: "Read summary".to_string(),
        kind: Some("read".to_string()),
        status: ToolCallStatus::Completed,
        content: vec![ToolCallContent::Content {
            content: ContentBlock::Text {
                text: "content-only summary line".to_string(),
            },
        }],
        locations: Vec::new(),
        raw_input: None,
        raw_output: Some(json!({"exit": 0})),
        agent_id: None,
        branch_id: None,
        subagent_id: None,
        detached: false,
        detached_at_epoch: None,
        turn_meta: None,
    };

    let mut projector = acpd_core::catalog_pager::CatalogProjectionState::with_boot_id("boot-o");
    let target = DetailTarget::Entry {
        entry_id: "tc-origin-1".to_string(),
        trace_entry_id: None,
    };
    let shell = EnvelopeShell {
        id: "det-origin-1".to_string(),
        message_type: "session.entry.detail.result".to_string(),
        timestamp: "2026-12-30T10:00:01Z".to_string(),
        node_id: Some("node-1".to_string()),
        correlation_id: Some("req-origin-1".to_string()),
    };
    let res = projector
        .build_entry_detail_page(
            "sess-1",
            &target,
            DetailSourceRef::Entry {
                entry: &entry,
                entry_id: "tc-origin-1",
                trace_entry_id: None,
            },
            None,
            None,
            None,
            &shell,
        )
        .expect("build detail page");
    assert_eq!(res.items.len(), 2);
    match &res.items[0] {
        DetailPageItem::ToolOutput { origin, data, .. } => {
            assert_eq!(*origin, ToolOutputOrigin::ContentText);
            assert_eq!(data, "content-only summary line");
        }
        other => panic!("expected ContentText ToolOutput first, got {other:?}"),
    }
    match &res.items[1] {
        DetailPageItem::ToolOutput { origin, .. } => {
            assert_eq!(*origin, ToolOutputOrigin::RawOutput);
        }
        other => panic!("expected RawOutput ToolOutput second, got {other:?}"),
    }
    let env_val = serde_json::to_value(shell.wrap(&res)).unwrap();
    validate_against_schema(&schema, &schema, &env_val, "detail.tool_output.origin")
        .expect("tool_output items with origin must validate against schema");
}

struct SubagentMultiplexMockFactory;

impl AgentTransportFactory for SubagentMultiplexMockFactory {
    fn connect<'a>(
        &'a self,
        _manifest: &'a ProviderManifest,
        _workspace_path: &'a str,
        _env_overrides: &'a BTreeMap<String, String>,
    ) -> Pin<Box<dyn Future<Output = acpd_core::error::Result<ConnectedTransport>> + Send + 'a>>
    {
        Box::pin(async move {
            let (client_read, mut agent_write) = tokio::io::duplex(64 * 1024);
            let (agent_read, client_write) = tokio::io::duplex(64 * 1024);

            tokio::spawn(async move {
                let mut reader = BufReader::new(agent_read).lines();
                while let Ok(Some(line)) = reader.next_line().await {
                    let Ok(frame) = serde_json::from_str::<JsonRpcFrame>(&line) else {
                        continue;
                    };
                    let Some(id) = frame.id.clone() else { continue };
                    let method = frame.method.as_deref().unwrap_or("");
                    let resp = match method {
                        "initialize" => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "protocolVersion": 1,
                                "agentCapabilities": {
                                    "subagents": {},
                                    "promptCapabilities": { "image": true }
                                }
                            }
                        }),
                        "session/new" => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "sessionId": "acp-parent-main" }
                        }),
                        "session/prompt" => {
                            let notifs = [
                                // 1. Parent starts streaming reply.
                                json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "acp-parent-main",
                                        "update": {
                                            "sessionUpdate": "agent_message_chunk",
                                            "messageId": "step-1",
                                            "content": { "type": "text", "text": "**Track summary** (`38" }
                                        }
                                    }
                                }),
                                // 2. Standard ACP `subagent_update` on parent sessionId.
                                json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "acp-parent-main",
                                        "update": {
                                            "sessionUpdate": "subagent_update",
                                            "sessionId": "acp-child-std-1",
                                            "title": "Standard Reviewer",
                                            "state": "running"
                                        }
                                    }
                                }),
                                // 3. Standard ACP child stream on distinct `params.sessionId`:
                                //    child usage_update + session_info_update MUST NOT pollute parent!
                                json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "acp-child-std-1",
                                        "update": {
                                            "sessionUpdate": "usage_update",
                                            "used": 999999,
                                            "size": 1000000
                                        }
                                    }
                                }),
                                json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "acp-child-std-1",
                                        "update": {
                                            "sessionUpdate": "session_info_update",
                                            "title": "WRONG CHILD TITLE"
                                        }
                                    }
                                }),
                                json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "acp-child-std-1",
                                        "update": {
                                            "sessionUpdate": "tool_call",
                                            "toolCallId": "std_child_tc_1",
                                            "title": "Read lib.rs",
                                            "kind": "read",
                                            "status": "completed"
                                        }
                                    }
                                }),
                                // 4. AGY flat-stream `<uuid>:call_...` tool call on parent `sessionId`.
                                json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "acp-parent-main",
                                        "update": {
                                            "sessionUpdate": "tool_call",
                                            "toolCallId": "4fe9b5d1-123e-4d54-b6f2-df6b3d67e931:call_1001",
                                            "title": "File /workspace/demo-app/AGENTS.md",
                                            "kind": "read",
                                            "status": "completed"
                                        }
                                    }
                                }),
                                // 5. Parent finishes streaming reply -> must stay unbroken!
                                json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "acp-parent-main",
                                        "update": {
                                            "sessionUpdate": "agent_message_chunk",
                                            "messageId": "step-1",
                                            "content": { "type": "text", "text": "f345c`) ready." }
                                        }
                                    }
                                }),
                            ];
                            for n in notifs {
                                let _ = agent_write.write_all(format!("{n}\n").as_bytes()).await;
                            }
                            let _ = agent_write.flush().await;
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "stopReason": "end_turn" }
                            })
                        }
                        _ => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
                    };
                    let _ = agent_write.write_all(format!("{resp}\n").as_bytes()).await;
                    let _ = agent_write.flush().await;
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
async fn engine_routes_standard_and_agy_subagents_without_splitting_parent_or_polluting_metadata() {
    use acpd_core::catalog_pager::{CatalogProjectionState, EnvelopeShell};
    use acpd_core::hub::{SessionSnapshotEvent, SubagentStatus, TranscriptEntry};

    let (schema, _) = load_schema_and_golden();
    let manifest = load_provider_manifest_str(AGY_MANIFEST_YAML, "antigravity.yaml")
        .expect("load agy manifest");

    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-desktop-1".to_string(),
            node_name: "Subagent Contract Node".to_string(),
            node_kind: NodeKind::Desktop,
            providers_dir: None,
            manifests: vec![manifest],
            coalesce_window_ms: 1,
            ..EngineConfig::default()
        },
        Arc::new(SubagentMultiplexMockFactory),
    )
    .await
    .expect("create engine");

    let mut rx = engine.subscribe_events();
    engine
        .handle_envelope(Envelope::new(
            "create-sub-1",
            "session.create",
            "2026-12-31T16:30:00Z",
            json!({
                "sessionId": "sess-sub-e2e",
                "title": "Parent Session",
                "workspacePath": "/workspace/demo-app",
                "agentId": "agy"
            }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "prompt-sub-1",
            "prompt.send",
            "2026-12-31T16:30:01Z",
            json!({
                "sessionId": "sess-sub-e2e",
                "prompt": "Run both subagent paths"
            }),
        ))
        .await;

    let mut saw_idle = false;
    let mut saw_subagents_replace = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            Ok(Ok(ev)) if ev.message_type == "session.delta" => {
                if let Some(ops) = ev.payload.get("ops").and_then(Value::as_array) {
                    for op in ops {
                        if op.get("op").and_then(Value::as_str) == Some("subagents_replace") {
                            saw_subagents_replace = true;
                        }
                        if op.get("op").and_then(Value::as_str) == Some("status_update")
                            && op.get("status").and_then(Value::as_str) == Some("idle")
                        {
                            saw_idle = true;
                        }
                    }
                }
                if saw_idle {
                    break;
                }
            }
            Ok(Ok(_)) => {}
            _ => break,
        }
    }
    assert!(saw_idle, "turn must settle to idle");
    assert!(
        saw_subagents_replace,
        "engine must emit subagents_replace delta"
    );

    // Fetch authoritative snapshot via `session.subscribe` and verify invariants + catalog schema!
    engine
        .handle_envelope(Envelope::new(
            "sub-snap-1",
            "session.subscribe",
            "2026-12-31T16:30:05Z",
            json!({ "sessionId": "sess-sub-e2e" }),
        ))
        .await;
    let mut snap_event: Option<SessionSnapshotEvent> = None;
    let snap_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < snap_deadline {
        match tokio::time::timeout(Duration::from_millis(300), rx.recv()).await {
            Ok(Ok(ev)) if ev.message_type == "session.snapshot" => {
                snap_event = Some(serde_json::from_value(ev.payload).expect("decode snapshot"));
                break;
            }
            Ok(Ok(_)) => {}
            _ => break,
        }
    }
    let snap = snap_event.expect("expected session.snapshot");
    assert_eq!(
        snap.header.title, "Parent Session",
        "child session_info_update must not rename parent"
    );
    assert_eq!(
        snap.usage.as_ref().map(|u| u.context_used),
        Some(0),
        "child usage_update must not clobber parent usage"
    );

    let parent_replies: Vec<&TranscriptEntry> = snap
        .entries
        .iter()
        .filter(|e| {
            matches!(
                e,
                TranscriptEntry::AssistantMessage {
                    subagent_id: None,
                    ..
                }
            )
        })
        .collect();
    assert_eq!(
        parent_replies.len(),
        1,
        "parent streaming reply must not be split"
    );
    assert!(matches!(
        parent_replies[0],
        TranscriptEntry::AssistantMessage { text, .. } if text == "**Track summary** (`38f345c`) ready."
    ));

    let sub_tools: Vec<&str> = snap
        .entries
        .iter()
        .filter_map(|e| match e {
            TranscriptEntry::ToolCall {
                subagent_id: Some(sid),
                ..
            } => Some(sid.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(
        sub_tools,
        vec!["acp-child-std-1", "4fe9b5d1-123e-4d54-b6f2-df6b3d67e931"]
    );
    assert_eq!(snap.subagents.len(), 2);
    let agy_sub = snap
        .subagents
        .iter()
        .find(|s| s.id == "4fe9b5d1-123e-4d54-b6f2-df6b3d67e931")
        .expect("AGY subagent record");
    assert_eq!(agy_sub.status, SubagentStatus::Completed);

    // Project to strict CatalogSessionSnapshot and validate against Hub Protocol v1 JSON Schema!
    let mut projector = CatalogProjectionState::with_boot_id("boot-sub");
    let shell = EnvelopeShell {
        id: "snap-cat-sub-1".to_string(),
        message_type: "session.snapshot".to_string(),
        timestamp: "2026-12-31T16:30:05Z".to_string(),
        node_id: Some("node-desktop-1".to_string()),
        correlation_id: Some("sub-snap-1".to_string()),
    };
    let cat_snap = projector
        .build_catalog_snapshot(&snap, &shell)
        .expect("build catalog snapshot");
    assert_eq!(cat_snap.subagents.len(), 2);
    let env_val = serde_json::to_value(shell.wrap(&cat_snap)).unwrap();
    validate_against_schema(&schema, &schema, &env_val, "catalog.snapshot.subagents").expect(
        "CatalogSessionSnapshot with subagents and subagentId must validate against schema",
    );
}

#[test]
fn host_maintenance_turn_contract_schema_and_catalog_projection() {
    use acpd_core::acp::{ParsedSessionUpdate, SessionPromptResult, StopReason, ToolCallStatus};
    use acpd_core::catalog_pager::{CatalogProjectionState, EnvelopeShell};
    use acpd_core::hub::{
        CatalogEntry, HostTurnMeta, HostTurnPillMeta, PromptSendRequest, QueuedPromptRecord,
        SessionSnapshotEvent, TranscriptEntry, TurnOrigin, TurnPresentation,
    };
    use acpd_core::reducer::{entry_turn_meta, SessionState};

    let (schema, _) = load_schema_and_golden();

    // 1. `prompt.send` with `turnMeta` validates cleanly against Hub Protocol v1 JSON Schema.
    let prompt_env = json!({
        "version": 1,
        "id": "msg-host-turn-1",
        "type": "prompt.send",
        "timestamp": "2026-12-31T17:20:00Z",
        "nodeId": "node-desktop-1",
        "payload": {
            "sessionId": "sess-host-turn-1",
            "prompt": "Summarize key decisions into KB.",
            "turnMeta": {
                "origin": "host",
                "presentation": "pill",
                "touchActivityTimestamp": false,
                "pillMeta": {
                    "label": "Distilled knowledge",
                    "icon": "sparkle",
                    "undoToken": "undo-kb-42"
                }
            }
        }
    });
    validate_against_schema(&schema, &schema, &prompt_env, "prompt.send.turnMeta")
        .expect("prompt.send with turnMeta must validate against schema");
    let parsed_req: PromptSendRequest = serde_json::from_value(prompt_env["payload"].clone())
        .expect("deserialize PromptSendRequest");
    assert_eq!(
        parsed_req.turn_meta.as_ref().map(|m| m.origin),
        Some(TurnOrigin::Host)
    );

    // 2. Pure state machine: auto-fills `hostTurnId = UserPrompt.id`, stamps all entries,
    //    preserves `header.updated_at` and placeholder title across the whole turn, and clears
    //    `active_turn_meta` once settled.
    let mut state = SessionState::new(
        "sess-host-turn-1",
        Some("node-desktop-1".to_string()),
        None,
        "/workspace/demo-app",
        "agy",
        "New Session",
        "2026-12-31T17:00:00Z",
    );
    let initial_updated_at = state.header.updated_at.clone();

    let host_meta = HostTurnMeta {
        origin: TurnOrigin::Host,
        presentation: None,             // resolves to Pill
        touch_activity_timestamp: None, // resolves to false
        host_turn_id: None,             // resolves to UserPrompt.id
        pill_meta: Some(HostTurnPillMeta {
            label: "Distilled knowledge".to_string(),
            icon: Some("sparkle".to_string()),
            undo_token: Some("undo-kb-42".to_string()),
        }),
    };
    state.apply_user_prompt_with_turn_meta(
        "Extract durable insights.",
        "2026-12-31T17:20:01Z",
        false,
        Vec::new(),
        None,
        None,
        None,
        None,
        None,
        None,
        Some(host_meta),
    );
    assert_eq!(
        state.header.updated_at, initial_updated_at,
        "host turn UserPrompt must preserve header.updated_at"
    );
    assert_eq!(
        state.header.title, "New Session",
        "host turn must not overwrite placeholder title"
    );

    state.apply_update(
        &ParsedSessionUpdate::AgentThoughtChunk {
            text: "Reviewing thread".to_string(),
            message_id: None,
            subagent_id: None,
        },
        "2026-12-31T17:20:02Z",
    );
    state.apply_update(
        &ParsedSessionUpdate::ToolCall {
            tool_call_id: "tc-kb-1".to_string(),
            title: "polyglot_kb_crystallize".to_string(),
            kind: Some("execute".to_string()),
            status: ToolCallStatus::Completed,
            locations: Vec::new(),
            content: Vec::new(),
            raw_input: Some(json!({"title": "ADR 0019"})),
            raw_output: Some(json!({"ok": true})),
            is_background_meta: false,
            subagent_id: None,
        },
        "2026-12-31T17:20:03Z",
    );
    state.apply_update(
        &ParsedSessionUpdate::SessionInfoUpdate {
            title: Some("Should Not Overwrite During Host Turn".to_string()),
            thread_status: None,
            goal: None,
        },
        "2026-12-31T17:20:04Z",
    );
    state.apply_update(
        &ParsedSessionUpdate::AgentMessageChunk {
            text: "Crystallized 1 note.".to_string(),
            message_id: Some("m-host-1".to_string()),
            phase: None,
            subagent_id: None,
        },
        "2026-12-31T17:20:05Z",
    );
    state.apply_turn_result(
        &SessionPromptResult {
            stop_reason: StopReason::EndTurn,
            usage: None,
            meta: None,
        },
        "2026-12-31T17:20:06Z",
        Some(5000),
    );

    assert_eq!(
        state.header.updated_at, initial_updated_at,
        "header.updated_at must remain frozen after full host maintenance turn"
    );
    assert_eq!(
        state.header.title, "New Session",
        "SessionInfoUpdate during host turn must not overwrite session title"
    );
    assert!(
        state.active_turn_meta().is_none(),
        "active_turn_meta must clear upon turn settlement"
    );

    // Delayed async SessionInfoUpdate arriving right after a host turn settles must still NOT
    // overwrite the session title (`Spear P1-2`).
    state.apply_update(
        &ParsedSessionUpdate::SessionInfoUpdate {
            title: Some("Delayed Host Turn Title Leak".to_string()),
            thread_status: None,
            goal: None,
        },
        "2026-12-31T17:20:07Z",
    );
    assert_eq!(
        state.header.title, "New Session",
        "delayed async SessionInfoUpdate right after host turn must not overwrite title"
    );

    // Queue-time sanitization drops empty pill labels and clamps oversized fields (`Shield P1-1`).
    let unsanitized = HostTurnMeta {
        origin: TurnOrigin::Host,
        presentation: Some(TurnPresentation::Pill),
        touch_activity_timestamp: Some(false),
        host_turn_id: Some("x".repeat(300)),
        pill_meta: Some(HostTurnPillMeta {
            label: "   ".to_string(),
            icon: Some("sparkle".to_string()),
            undo_token: None,
        }),
    }
    .sanitize_bounds();
    assert!(unsanitized.pill_meta.is_none());
    assert!(unsanitized
        .host_turn_id
        .as_deref()
        .is_some_and(|s| s.len() <= acpd_core::hub::MAX_HOST_TURN_ID_BYTES));
    assert_eq!(state.entries.len(), 4);
    let expected_host_turn_id = match &state.entries[0] {
        TranscriptEntry::UserPrompt { id, .. } => id.clone(),
        other => panic!("expected UserPrompt, got {other:?}"),
    };
    for entry in &state.entries {
        let meta = entry_turn_meta(entry).expect("every host-turn entry must carry turnMeta");
        assert_eq!(meta.origin, TurnOrigin::Host);
        assert_eq!(meta.presentation, Some(TurnPresentation::Pill));
        assert_eq!(meta.touch_activity_timestamp, Some(false));
        assert_eq!(
            meta.host_turn_id.as_deref(),
            Some(expected_host_turn_id.as_str())
        );
    }

    // 3. Subsequent normal user turn advances `header.updated_at` and has `turn_meta == None`.
    state.apply_user_prompt(
        "Real human question",
        "2026-12-31T17:25:00Z",
        false,
        None,
        None,
        None,
    );
    assert_eq!(
        state.header.updated_at.as_deref(),
        Some("2026-12-31T17:25:00Z")
    );
    assert_eq!(state.header.title, "Real human question");
    assert!(entry_turn_meta(state.entries.last().unwrap()).is_none());

    // 4. Catalog projection preserves `turnMeta` on all 4 entry kinds + queued items and validates.
    let snap = SessionSnapshotEvent {
        header: state.header.clone(),
        seq: 10,
        entries: state.entries.clone(),
        plan: Vec::new(),
        usage: None,
        goal: None,
        config_options: Vec::new(),
        available_commands: Vec::new(),
        pending_approvals: Vec::new(),
        acp_session_id: None,
        provider_affinities: Default::default(),
        mainline_epoch: 0,
        side_branches: Vec::new(),
        branch_handles: Vec::new(),
        queued_prompts: vec![QueuedPromptRecord {
            id: "q-host-1".to_string(),
            text: "Queued maintenance".to_string(),
            blocks: Vec::new(),
            attachments: Vec::new(),
            workflow_mode_name: None,
            sender_device_name: None,
            source_session_id: None,
            source_session_title: None,
            delegation_depth: None,
            delegation_chain: Vec::new(),
            config_overrides: Default::default(),
            restore_config_after_turn: Default::default(),
            created_at_ms: Some(1_798_737_600_000),
            created_at: Some("2026-12-31T17:20:00Z".to_string()),
            is_child_completion_notification: false,
            turn_meta: Some(HostTurnMeta {
                origin: TurnOrigin::Host,
                presentation: Some(TurnPresentation::Hidden),
                touch_activity_timestamp: Some(false),
                host_turn_id: Some("ht-queued-1".to_string()),
                pill_meta: None,
            }),
        }],
        is_queue_paused: false,
        queue_pause_reason: None,
        bypass_permissions: false,
        steer_phase: Default::default(),
        steer_buffer: Vec::new(),
        background_tasks: Vec::new(),
        subagents: Vec::new(),
    };
    let mut projector = CatalogProjectionState::with_boot_id("boot-host-turn");
    let shell = EnvelopeShell {
        id: "snap-cat-host-turn-1".to_string(),
        message_type: "session.snapshot".to_string(),
        timestamp: "2026-12-31T17:25:01Z".to_string(),
        node_id: Some("node-desktop-1".to_string()),
        correlation_id: Some("ht-snap-1".to_string()),
    };
    let cat_snap = projector
        .build_catalog_snapshot(&snap, &shell)
        .expect("build catalog snapshot");
    assert_eq!(cat_snap.entries.len(), 5);
    for entry in &cat_snap.entries[..4] {
        let tm = match entry {
            CatalogEntry::UserPrompt { turn_meta, .. }
            | CatalogEntry::Thought { turn_meta, .. }
            | CatalogEntry::ToolCall { turn_meta, .. }
            | CatalogEntry::AssistantMessage { turn_meta, .. } => turn_meta.as_ref(),
            other => panic!("unexpected catalog entry: {other:?}"),
        }
        .expect("CatalogEntry must preserve turnMeta");
        assert_eq!(
            tm.host_turn_id.as_deref(),
            Some(expected_host_turn_id.as_str())
        );
    }
    assert_eq!(
        cat_snap.queued_prompts[0]
            .turn_meta
            .as_ref()
            .and_then(|m| m.host_turn_id.as_deref()),
        Some("ht-queued-1")
    );
    let env_val = serde_json::to_value(shell.wrap(&cat_snap)).unwrap();
    validate_against_schema(&schema, &schema, &env_val, "catalog.snapshot.turnMeta")
        .expect("CatalogSessionSnapshot with turnMeta must validate against schema");
}

#[test]
fn orchestration_wakeup_control_and_child_completed_plg44_validate_against_schema() {
    use acpd_core::hub::{
        ChildCompletedEvent, ChildCompletionStatus, InboundCommand,
        OrchestrationWakeupControlAction, OrchestrationWakeupControlRequest, SendToSessionRequest,
    };

    let (schema, _) = load_schema_and_golden();
    let wrap = |msg_type: &str, payload: Value| {
        let mut env = Envelope::new("msg-plg44-1", msg_type, "2027-01-01T00:00:00Z", payload);
        env.node_id = Some("node-desktop-1".to_string());
        serde_json::to_value(&env).expect("serialize envelope")
    };

    // 1. All 3 OrchestrationWakeupControlRequest actions round-trip through InboundCommand & schema.
    let cases = vec![
        OrchestrationWakeupControlRequest {
            action: OrchestrationWakeupControlAction::Register,
            parent_session_id: "parent-1".to_string(),
            dispatch_id: Some("disp-1".to_string()),
            wait_for_turn: true,
            completed: false,
            child_node_id: Some("node-remote".to_string()),
            child_session_id: Some("child-1".to_string()),
            observed_turn_index: None,
            observed_mainline_epoch: None,
        },
        OrchestrationWakeupControlRequest {
            action: OrchestrationWakeupControlAction::CompleteSync,
            parent_session_id: "parent-1".to_string(),
            dispatch_id: Some("disp-1".to_string()),
            wait_for_turn: false,
            completed: true,
            child_node_id: Some("node-remote".to_string()),
            child_session_id: Some("child-1".to_string()),
            observed_turn_index: Some(3),
            observed_mainline_epoch: Some(1),
        },
        OrchestrationWakeupControlRequest {
            action: OrchestrationWakeupControlAction::Observe,
            parent_session_id: "parent-1".to_string(),
            dispatch_id: None,
            wait_for_turn: false,
            completed: false,
            child_node_id: Some("node-remote".to_string()),
            child_session_id: Some("child-1".to_string()),
            observed_turn_index: Some(4),
            observed_mainline_epoch: Some(1),
        },
    ];
    for req in cases {
        let payload = serde_json::to_value(&req).expect("serialize wakeup control");
        let env_val = wrap("orchestration.wakeup.control", payload.clone());
        validate_against_schema(&schema, &schema, &env_val, "orchestration.wakeup.control")
            .expect("orchestration.wakeup.control must validate against hub schema");
        let parsed = InboundCommand::parse("orchestration.wakeup.control", payload)
            .expect("InboundCommand decode");
        assert!(matches!(parsed, InboundCommand::OrchestrationWakeupControl(r) if r == req));
    }

    // 2. ChildCompletedEvent with dispatchId, childTurnIndex, and childMainlineEpoch validates.
    let cc = ChildCompletedEvent {
        parent_node_id: Some("node-desktop-1".to_string()),
        parent_session_id: "parent-1".to_string(),
        child_session_id: "child-1".to_string(),
        child_title: Some("Worker".to_string()),
        source_node_id: "node-mobile-1".to_string(),
        source_session_id: "child-1".to_string(),
        status: ChildCompletionStatus::Completed,
        summary: "All tests green".to_string(),
        completed_at: "2027-01-01T00:01:00Z".to_string(),
        notify_parent_on_complete: true,
        dispatch_id: Some("disp-1".to_string()),
        child_turn_index: Some(3),
        child_mainline_epoch: Some(1),
    };
    let cc_env = wrap(
        "orchestration.child_completed",
        serde_json::to_value(&cc).expect("serialize child_completed"),
    );
    validate_against_schema(&schema, &schema, &cc_env, "orchestration.child_completed")
        .expect("ChildCompletedEvent with PLG-44 fields must validate against schema");

    // 3. SendToSessionRequest with dispatchId validates.
    let send_req: SendToSessionRequest = serde_json::from_value(json!({
        "prompt": "check status",
        "sessionId": "child-1",
        "waitForTurn": true,
        "notifyParentOnComplete": true,
        "dispatchId": "disp-1"
    }))
    .expect("decode SendToSessionRequest");
    let send_env = wrap(
        "orchestration.send_to_session",
        serde_json::to_value(&send_req).expect("serialize send_to_session"),
    );
    validate_against_schema(&schema, &schema, &send_env, "orchestration.send_to_session")
        .expect("SendToSessionRequest with dispatchId must validate against schema");
}
