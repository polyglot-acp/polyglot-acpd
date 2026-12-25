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

fn assert_no_duplicate_json_keys(raw: &str, label: &str) {
    struct DuplicateKeyChecker<'a> {
        bytes: &'a [u8],
        pos: usize,
    }

    impl<'a> DuplicateKeyChecker<'a> {
        fn skip_ws(&mut self) {
            while self.pos < self.bytes.len()
                && matches!(self.bytes[self.pos], b' ' | b'\t' | b'\r' | b'\n')
            {
                self.pos += 1;
            }
        }

        fn parse_string(&mut self) -> Result<String, String> {
            self.skip_ws();
            if self.bytes.get(self.pos) != Some(&b'"') {
                return Err(format!("expected '\"' at byte {}", self.pos));
            }
            let start = self.pos;
            self.pos += 1;
            while self.pos < self.bytes.len() {
                match self.bytes[self.pos] {
                    b'\\' => self.pos += 2,
                    b'"' => {
                        self.pos += 1;
                        let slice = std::str::from_utf8(&self.bytes[start..self.pos])
                            .map_err(|e| e.to_string())?;
                        return serde_json::from_str::<String>(slice).map_err(|e| e.to_string());
                    }
                    _ => self.pos += 1,
                }
            }
            Err(format!("unterminated string starting at byte {start}"))
        }

        fn parse_value(&mut self, path: &str) -> Result<(), String> {
            self.skip_ws();
            let Some(&b) = self.bytes.get(self.pos) else {
                return Err(format!("{path}: unexpected EOF"));
            };
            match b {
                b'{' => {
                    self.pos += 1;
                    self.skip_ws();
                    if self.bytes.get(self.pos) == Some(&b'}') {
                        self.pos += 1;
                        return Ok(());
                    }
                    let mut seen = std::collections::BTreeSet::new();
                    loop {
                        let key = self.parse_string()?;
                        if !seen.insert(key.clone()) {
                            return Err(format!("{path}: duplicate JSON key \"{key}\""));
                        }
                        self.skip_ws();
                        if self.bytes.get(self.pos) != Some(&b':') {
                            return Err(format!("{path}.{key}: expected ':'"));
                        }
                        self.pos += 1;
                        self.parse_value(&format!("{path}.{key}"))?;
                        self.skip_ws();
                        match self.bytes.get(self.pos) {
                            Some(&b',') => self.pos += 1,
                            Some(&b'}') => {
                                self.pos += 1;
                                return Ok(());
                            }
                            _ => return Err(format!("{path}: expected ',' or '}}'")),
                        }
                    }
                }
                b'[' => {
                    self.pos += 1;
                    self.skip_ws();
                    if self.bytes.get(self.pos) == Some(&b']') {
                        self.pos += 1;
                        return Ok(());
                    }
                    let mut idx = 0usize;
                    loop {
                        self.parse_value(&format!("{path}[{idx}]"))?;
                        idx += 1;
                        self.skip_ws();
                        match self.bytes.get(self.pos) {
                            Some(&b',') => self.pos += 1,
                            Some(&b']') => {
                                self.pos += 1;
                                return Ok(());
                            }
                            _ => return Err(format!("{path}: expected ',' or ']'")),
                        }
                    }
                }
                b'"' => {
                    let _ = self.parse_string()?;
                    Ok(())
                }
                _ => {
                    while self.pos < self.bytes.len()
                        && !matches!(
                            self.bytes[self.pos],
                            b',' | b'}' | b']' | b' ' | b'\t' | b'\r' | b'\n'
                        )
                    {
                        self.pos += 1;
                    }
                    Ok(())
                }
            }
        }
    }

    let mut checker = DuplicateKeyChecker {
        bytes: raw.as_bytes(),
        pos: 0,
    };
    if let Err(err) = checker.parse_value("$") {
        panic!("{label} failed strict JSON duplicate-key check: {err}");
    }
}

fn load_schema_and_golden() -> (Value, BTreeMap<String, Value>) {
    assert_no_duplicate_json_keys(HUB_SCHEMA_RAW, "spec/hub-protocol-v1.schema.json");
    assert_no_duplicate_json_keys(
        GOLDEN_FIXTURES_RAW,
        "spec/fixtures/hub_protocol_v1_golden.json",
    );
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
            let typed: SessionSnapshotEvent =
                serde_json::from_value(payload).expect("decode SessionSnapshotEvent");
            serde_json::to_value(&typed).expect("encode SessionSnapshotEvent")
        }
        "session.delta" => {
            let typed: SessionDelta = serde_json::from_value(payload).expect("decode SessionDelta");
            serde_json::to_value(&typed).expect("encode SessionDelta")
        }
        "approval.requested" => {
            let typed: ApprovalRequestedEvent =
                serde_json::from_value(payload).expect("decode ApprovalRequestedEvent");
            serde_json::to_value(&typed).expect("encode ApprovalRequestedEvent")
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
            let typed: SessionBranchPeekResult =
                serde_json::from_value(payload).expect("decode SessionBranchPeekResult");
            serde_json::to_value(&typed).expect("encode SessionBranchPeekResult")
        }
        _ => {
            let cmd = InboundCommand::parse(msg_type, payload)
                .unwrap_or_else(|err| panic!("failed to parse inbound `{msg_type}`: {err:?}"));
            match cmd {
                InboundCommand::SessionCreate(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::SessionSubscribe(r) => serde_json::to_value(&r).unwrap(),
                InboundCommand::PromptSend(r) => serde_json::to_value(&r).unwrap(),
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
    let mut saw_bg_task_cancel = false;

    let mut mismatches = Vec::new();
    for (name, env_val) in &cases {
        validate_against_schema(&schema, &schema, env_val, name)
            .unwrap_or_else(|err| panic!("golden fixture `{name}` failed schema check: {err}"));

        let mut env: Envelope = serde_json::from_value(env_val.clone())
            .unwrap_or_else(|err| panic!("golden fixture `{name}` failed Envelope decode: {err}"));
        let orig_payload = env.payload.clone();
        let reencoded_payload = roundtrip_typed_payload(&env.message_type, env.payload);

        if name == "session_snapshot_active" {
            let snap: acpd_core::hub::SessionSnapshotEvent =
                serde_json::from_value(reencoded_payload.clone()).expect("redecode snapshot");
            saw_assistant_message = snap
                .entries
                .iter()
                .any(|e| matches!(e, acpd_core::hub::TranscriptEntry::AssistantMessage { .. }));
        }
        if env.message_type == "host.hook.invoke" {
            saw_host_hook_invoke = true;
        }
        if env.message_type == "orchestration.child_completed" {
            saw_child_completed = true;
        }
        if env.message_type == "session.background_task.cancel" {
            saw_bg_task_cancel = true;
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
        saw_bg_task_cancel,
        "golden suite must cover session.background_task.cancel"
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
