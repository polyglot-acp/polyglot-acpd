//! Contract tests verifying `acpd-core` inbound/outbound Hub Protocol v1 envelopes against
//! `spec/hub-protocol-v1.schema.json` and `spec/fixtures/hub_protocol_v1_golden.json`.
//!
//! No code generation: native Rust types stay idiomatic while tests enforce schema and
//! cross-repo golden fixture parity on every `cargo test`.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use acpd_core::acp::JsonRpcFrame;
use acpd_core::engine::{AcpdEngine, AgentTransportFactory, ConnectedTransport, EngineConfig};
use acpd_core::hub::{EngineLaggedEvent, Envelope, InboundCommand, NodeKind};
use acpd_core::provider::{load_provider_manifest_str, ProviderManifest};
use acpd_core::transport::JsonRpcPeer;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::Mutex;

const HUB_SCHEMA_RAW: &str = include_str!("../../../spec/hub-protocol-v1.schema.json");
const GOLDEN_FIXTURES_RAW: &str =
    include_str!("../../../spec/fixtures/hub_protocol_v1_golden.json");
const AGY_MANIFEST_YAML: &str = include_str!("../../../spec/providers/antigravity.yaml");

fn validate_against_schema(
    root: &Value,
    schema: &Value,
    value: &Value,
    path: &str,
) -> Result<(), String> {
    if let Some(ref_str) = schema.get("$ref").and_then(Value::as_str) {
        let def_name = ref_str
            .strip_prefix("#/$defs/")
            .ok_or_else(|| format!("{path}: unsupported $ref {ref_str}"))?;
        let target = root
            .get("$defs")
            .and_then(|d| d.get(def_name))
            .ok_or_else(|| format!("{path}: missing $defs/{def_name}"))?;
        return validate_against_schema(root, target, value, path);
    }

    if let Some(const_val) = schema.get("const") {
        if value != const_val {
            return Err(format!("{path}: expected const {const_val}, got {value}"));
        }
    }

    if let Some(enum_vals) = schema.get("enum").and_then(Value::as_array) {
        if !enum_vals.iter().any(|allowed| allowed == value) {
            return Err(format!("{path}: value {value} not in enum {:?}", enum_vals));
        }
    }

    if let Some(one_of) = schema.get("oneOf").and_then(Value::as_array) {
        let mut errors = Vec::new();
        let mut matched = 0usize;
        for (idx, branch) in one_of.iter().enumerate() {
            match validate_against_schema(root, branch, value, path) {
                Ok(()) => matched += 1,
                Err(e) => errors.push(format!("branch[{idx}]: {e}")),
            }
        }
        if matched != 1 {
            return Err(format!(
                "{path}: expected exactly 1 oneOf match, got {matched} ({})",
                errors.join("; ")
            ));
        }
    }

    if let Some(all_of) = schema.get("allOf").and_then(Value::as_array) {
        for branch in all_of {
            if let Some(if_schema) = branch.get("if") {
                if validate_against_schema(root, if_schema, value, path).is_ok() {
                    if let Some(then_schema) = branch.get("then") {
                        validate_against_schema(root, then_schema, value, path)?;
                    }
                }
            } else {
                validate_against_schema(root, branch, value, path)?;
            }
        }
    }

    if let Some(type_spec) = schema.get("type") {
        let allowed_types: Vec<&str> = match type_spec {
            Value::String(s) => vec![s.as_str()],
            Value::Array(arr) => arr.iter().filter_map(Value::as_str).collect(),
            _ => Vec::new(),
        };
        let actual_matches = allowed_types.iter().any(|t| match *t {
            "null" => value.is_null(),
            "boolean" => value.is_boolean(),
            "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
            "number" => value.is_number(),
            "string" => value.is_string(),
            "array" => value.is_array(),
            "object" => value.is_object(),
            _ => false,
        });
        if !allowed_types.is_empty() && !actual_matches {
            return Err(format!(
                "{path}: expected type {:?}, got {value}",
                allowed_types
            ));
        }
    }

    if let Some(s) = value.as_str() {
        if let Some(min_len) = schema.get("minLength").and_then(Value::as_u64) {
            if (s.chars().count() as u64) < min_len {
                return Err(format!("{path}: string shorter than minLength {min_len}"));
            }
        }
    }

    if let Some(n) = value.as_i64() {
        if let Some(min) = schema.get("minimum").and_then(Value::as_i64) {
            if n < min {
                return Err(format!("{path}: {n} < minimum {min}"));
            }
        }
        if let Some(max) = schema.get("maximum").and_then(Value::as_i64) {
            if n > max {
                return Err(format!("{path}: {n} > maximum {max}"));
            }
        }
    }

    if let Some(arr) = value.as_array() {
        if let Some(min_items) = schema.get("minItems").and_then(Value::as_u64) {
            if (arr.len() as u64) < min_items {
                return Err(format!(
                    "{path}: array length {} < minItems {min_items}",
                    arr.len()
                ));
            }
        }
        if let Some(item_schema) = schema.get("items") {
            for (idx, item) in arr.iter().enumerate() {
                validate_against_schema(root, item_schema, item, &format!("{path}[{idx}]"))?;
            }
        }
    }

    if let Some(obj) = value.as_object() {
        if let Some(req) = schema.get("required").and_then(Value::as_array) {
            for key in req.iter().filter_map(Value::as_str) {
                if !obj.contains_key(key) {
                    return Err(format!("{path}: missing required field \"{key}\""));
                }
            }
        }
        let props = schema.get("properties").and_then(Value::as_object);
        let disallow_additional =
            schema.get("additionalProperties").and_then(Value::as_bool) == Some(false);
        for (k, v) in obj {
            if let Some(prop_schema) = props.and_then(|p| p.get(k)) {
                validate_against_schema(root, prop_schema, v, &format!("{path}.{k}"))?;
            } else if disallow_additional {
                return Err(format!("{path}: unexpected additional property \"{k}\""));
            }
        }
    }

    Ok(())
}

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

#[test]
fn golden_hub_fixtures_validate_against_schema() {
    let (schema, cases) = load_schema_and_golden();
    assert!(!cases.is_empty(), "golden fixture suite must not be empty");
    for (name, env_val) in &cases {
        validate_against_schema(&schema, &schema, env_val, name)
            .unwrap_or_else(|err| panic!("golden fixture `{name}` failed schema check: {err}"));
    }
}

#[test]
fn inbound_golden_fixtures_decode_without_dropping_fields() {
    let (_schema, cases) = load_schema_and_golden();

    // 1. Web pure-image prompt.send must preserve bytesBase64 and mimeType without dropping fields.
    let img_env: Envelope =
        serde_json::from_value(cases["prompt_send_web_image_only"].clone()).expect("env");
    let orig_att_keys: BTreeSet<String> = img_env.payload["attachments"][0]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    let cmd = InboundCommand::parse(&img_env.message_type, img_env.payload)
        .expect("parse prompt_send_web_image_only");
    match cmd {
        InboundCommand::PromptSend(req) => {
            assert_eq!(req.session_id, "sess-golden-1");
            assert_eq!(req.prompt, "");
            assert_eq!(req.attachments.len(), 1);
            let att = &req.attachments[0];
            assert_eq!(att.mime_type.as_deref(), Some("image/png"));
            assert!(att.bytes_base64.as_deref().is_some_and(|s| s.len() > 20));
            // Verify every non-metadata key from the golden attachment survived deserialization.
            let reencoded = serde_json::to_value(att).expect("serialize attachment");
            for key in ["kind", "displayName", "mimeType", "bytesBase64"] {
                assert!(orig_att_keys.contains(key), "fixture missing {key}");
                assert!(
                    reencoded.get(key).is_some_and(|v| !v.is_null()),
                    "acpd dropped golden attachment field `{key}`"
                );
            }
        }
        other => panic!("expected PromptSend, got {other:?}"),
    }

    // 2. Text + quote + file prompt.send.
    let quote_env: Envelope =
        serde_json::from_value(cases["prompt_send_text_and_quote"].clone()).expect("env");
    let cmd = InboundCommand::parse(&quote_env.message_type, quote_env.payload)
        .expect("parse prompt_send_text_and_quote");
    match cmd {
        InboundCommand::PromptSend(req) => {
            assert_eq!(req.attachments.len(), 2);
            assert_eq!(
                req.attachments[0].quoted_text.as_deref(),
                Some("Schema validation beats codegen.")
            );
            assert_eq!(
                req.attachments[1].path.as_deref(),
                Some("/repo/crates/acpd-core/src/hub.rs")
            );
        }
        other => panic!("expected PromptSend, got {other:?}"),
    }

    // 3. session.subscribe with fromSeq.
    let sub_env: Envelope =
        serde_json::from_value(cases["session_subscribe_from_seq"].clone()).expect("env");
    match InboundCommand::parse(&sub_env.message_type, sub_env.payload).expect("parse subscribe") {
        InboundCommand::SessionSubscribe(req) => {
            assert_eq!(req.session_id, "sess-golden-1");
            assert_eq!(req.from_seq, Some(147));
        }
        other => panic!("expected SessionSubscribe, got {other:?}"),
    }

    // 4. node.file.transfer.{init,chunk,commit,abort} round-trip decode.
    let init_env: Envelope =
        serde_json::from_value(cases["node_file_transfer_init"].clone()).expect("env");
    match InboundCommand::parse(&init_env.message_type, init_env.payload).expect("parse init") {
        InboundCommand::NodeFileTransferInit(req) => {
            assert_eq!(req.transfer_id, "xfer_golden_001");
            assert_eq!(req.filename, "design-spec.pdf");
            assert_eq!(req.byte_size, 11);
            assert_eq!(req.preferred_transport.as_deref(), Some("relay_chunked"));
        }
        other => panic!("expected NodeFileTransferInit, got {other:?}"),
    }

    let chunk_env: Envelope =
        serde_json::from_value(cases["node_file_transfer_chunk"].clone()).expect("env");
    match InboundCommand::parse(&chunk_env.message_type, chunk_env.payload).expect("parse chunk") {
        InboundCommand::NodeFileTransferChunk(req) => {
            assert_eq!(req.transfer_id, "xfer_golden_001");
            assert_eq!(req.offset, 0);
            assert_eq!(req.data_base64, "aGVsbG8gd29ybGQ=");
            assert_eq!(req.is_last, Some(true));
        }
        other => panic!("expected NodeFileTransferChunk, got {other:?}"),
    }

    let commit_env: Envelope =
        serde_json::from_value(cases["node_file_transfer_commit"].clone()).expect("env");
    match InboundCommand::parse(&commit_env.message_type, commit_env.payload).expect("parse commit")
    {
        InboundCommand::NodeFileTransferCommit(req) => {
            assert_eq!(req.transfer_id, "xfer_golden_001");
            assert!(req.sha256.is_some());
        }
        other => panic!("expected NodeFileTransferCommit, got {other:?}"),
    }

    let abort_env: Envelope =
        serde_json::from_value(cases["node_file_transfer_abort"].clone()).expect("env");
    match InboundCommand::parse(&abort_env.message_type, abort_env.payload).expect("parse abort") {
        InboundCommand::NodeFileTransferAbort(req) => {
            assert_eq!(req.transfer_id, "xfer_golden_001");
            assert_eq!(req.reason.as_deref(), Some("user_removed_attachment"));
        }
        other => panic!("expected NodeFileTransferAbort, got {other:?}"),
    }

    // 5. ADR 0007 multi-branch & autonomous extensions round-trip decode.
    let rich_bc: Envelope =
        serde_json::from_value(cases["session_branch_broadcast_rich"].clone()).expect("env");
    match InboundCommand::parse(&rich_bc.message_type, rich_bc.payload).expect("parse broadcast") {
        InboundCommand::SessionBranchBroadcast(req) => {
            assert_eq!(req.session_id, "sess-golden-1");
            assert_eq!(req.targets.len(), 2);
            assert_eq!(
                req.targets[0]
                    .config_overrides
                    .get("model")
                    .map(String::as_str),
                Some("gemini-4-neon")
            );
            assert_eq!(
                req.return_policy,
                Some(acpd_core::hub::BranchReturnPolicy::AgentDecided)
            );
            assert_eq!(req.max_rounds, Some(2));
        }
        other => panic!("expected SessionBranchBroadcast, got {other:?}"),
    }

    let land_batch: Envelope =
        serde_json::from_value(cases["session_branch_land_batch"].clone()).expect("env");
    match InboundCommand::parse(&land_batch.message_type, land_batch.payload)
        .expect("parse land_batch")
    {
        InboundCommand::SessionBranchLandBatch(req) => {
            assert_eq!(req.session_id, "sess-golden-1");
            assert_eq!(req.branch_ids, vec!["br-agy-1", "br-deepseek-1"]);
            assert!(!req.switch_adopted);
            assert_eq!(req.landed_by, Some(acpd_core::hub::BranchLandedBy::User));
            assert_eq!(
                req.summary_texts.get("br-agy-1").map(String::as_str),
                Some("Verified lock-free read path.")
            );
        }
        other => panic!("expected SessionBranchLandBatch, got {other:?}"),
    }

    let cancel_env: Envelope =
        serde_json::from_value(cases["session_branch_cancel"].clone()).expect("env");
    match InboundCommand::parse(&cancel_env.message_type, cancel_env.payload).expect("parse cancel")
    {
        InboundCommand::SessionBranchCancel(req) => {
            assert_eq!(req.session_id, "sess-golden-1");
            assert_eq!(req.branch_id, "br-deepseek-1");
        }
        other => panic!("expected SessionBranchCancel, got {other:?}"),
    }

    let search_env: Envelope =
        serde_json::from_value(cases["session_search_branch_scope"].clone()).expect("env");
    match InboundCommand::parse(&search_env.message_type, search_env.payload).expect("parse search")
    {
        InboundCommand::SessionSearch(req) => {
            assert_eq!(req.query, "caching");
            assert_eq!(req.scope, acpd_core::hub::SessionSearchScope::Branch);
            assert_eq!(req.branch_id.as_deref(), Some("br-agy-1"));
        }
        other => panic!("expected SessionSearch, got {other:?}"),
    }

    // 6. ADR 0007 v2 wire extensions round-trip decode without dropping fields.
    let reset_v2: Envelope =
        serde_json::from_value(cases["session_mainline_reset_include_anchor"].clone())
            .expect("env");
    match InboundCommand::parse(&reset_v2.message_type, reset_v2.payload).expect("parse reset v2") {
        InboundCommand::SessionMainlineReset(req) => {
            assert_eq!(req.session_id, "sess-golden-1");
            assert_eq!(req.anchor_entry_id, "entry-u2");
            assert!(req.include_anchor);
            assert_eq!(req.reason.as_deref(), Some("rewind_user_turn"));
        }
        other => panic!("expected SessionMainlineReset, got {other:?}"),
    }

    let land_v2: Envelope =
        serde_json::from_value(cases["session_branch_land_v2"].clone()).expect("env");
    match InboundCommand::parse(&land_v2.message_type, land_v2.payload).expect("parse land v2") {
        InboundCommand::SessionBranchLand(req) => {
            assert_eq!(req.branch_id, "br-agy-1");
            assert_eq!(req.merge_group_id.as_deref(), Some("mg-golden-0001"));
            assert!(req.skip_summarization);
        }
        other => panic!("expected SessionBranchLand, got {other:?}"),
    }

    let land_batch_v2: Envelope =
        serde_json::from_value(cases["session_branch_land_batch_v2"].clone()).expect("env");
    match InboundCommand::parse(&land_batch_v2.message_type, land_batch_v2.payload)
        .expect("parse land_batch v2")
    {
        InboundCommand::SessionBranchLandBatch(req) => {
            assert_eq!(req.branch_ids, vec!["br-agy-1", "br-deepseek-1"]);
            assert_eq!(req.merge_group_id.as_deref(), Some("mg-golden-0002"));
            assert!(!req.skip_summarization);
        }
        other => panic!("expected SessionBranchLandBatch, got {other:?}"),
    }

    let reset_res_v2: acpd_core::hub::SessionMainlineResetResult =
        serde_json::from_value(cases["session_mainline_reset_result_v2"]["payload"].clone())
            .expect("decode reset result v2");
    assert_eq!(reset_res_v2.unlanded_branch_ids, vec!["br-u1-1"]);
    assert!(!reset_res_v2.no_op);

    let reset_res_noop: acpd_core::hub::SessionMainlineResetResult =
        serde_json::from_value(cases["session_mainline_reset_result_noop"]["payload"].clone())
            .expect("decode reset result noop");
    assert!(reset_res_noop.no_op);
    assert_eq!(reset_res_noop.mainline_epoch, 0);

    let land_res_v2: acpd_core::hub::SessionBranchLandResult =
        serde_json::from_value(cases["session_branch_land_result_v2"]["payload"].clone())
            .expect("decode land result v2");
    assert_eq!(
        land_res_v2.merge_group_id.as_deref(),
        Some("mg-golden-0001")
    );
    assert!(land_res_v2.summarized);

    let land_batch_res_v2: acpd_core::hub::SessionBranchLandBatchResult =
        serde_json::from_value(cases["session_branch_land_batch_result_v2"]["payload"].clone())
            .expect("decode land_batch result v2");
    assert_eq!(
        land_batch_res_v2.merge_group_id.as_deref(),
        Some("mg-golden-0002")
    );
    assert!(land_batch_res_v2.items[0].summarized);
    assert!(!land_batch_res_v2.items[1].summarized);

    let delta_v2: acpd_core::hub::SessionDelta =
        serde_json::from_value(cases["session_delta_v2_convergence_and_reset"]["payload"].clone())
            .expect("decode delta v2");
    assert_eq!(delta_v2.ops.len(), 3);

    // 7. approval.decide.
    let apr_env: Envelope =
        serde_json::from_value(cases["approval_decide_allow"].clone()).expect("env");
    match InboundCommand::parse(&apr_env.message_type, apr_env.payload).expect("parse approval") {
        InboundCommand::ApprovalDecide(req) => {
            assert_eq!(req.approval_id, "apr-golden-1");
            assert_eq!(req.session_id, "sess-golden-1");
            assert_eq!(req.decided_by_device_id.as_deref(), Some("web-client-1"));
        }
        other => panic!("expected ApprovalDecide, got {other:?}"),
    }

    // 8. ADR 0004 session.compact and CompactionEntry + extended SessionUsage delta round-trip.
    let compact_env: Envelope =
        serde_json::from_value(cases["session_compact_manual"].clone()).expect("env");
    match InboundCommand::parse(&compact_env.message_type, compact_env.payload)
        .expect("parse session.compact")
    {
        InboundCommand::SessionCompact(req) => {
            assert_eq!(req.session_id, "sess-golden-1");
            assert_eq!(
                req.instructions.as_deref(),
                Some("Keep open TODOs and protocol decisions.")
            );
            assert_eq!(req.trigger, Some(acpd_core::acp::CompactionTrigger::Manual));
        }
        other => panic!("expected SessionCompact, got {other:?}"),
    }
    let compact_delta: acpd_core::hub::SessionDelta =
        serde_json::from_value(cases["session_delta_compaction_and_usage"]["payload"].clone())
            .expect("decode compaction delta");
    assert_eq!(compact_delta.ops.len(), 2);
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
