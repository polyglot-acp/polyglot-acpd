//! Deterministic contract test suite for ADR 0016 Unified Knowledge & Session Taxonomy
//! (`spec/knowledge-v1.schema.json`, `spec/fixtures/knowledge_v1_golden.json`, and the 5 opt-in
//! `polyglot_taxonomy_*` standard host extension tools).

use std::collections::BTreeSet;

use acpd_core::mcp::{
    standard_extension_tool_catalog, taxonomy_extension_tools, validate_tool_arguments,
    McpToolDefinition, TOOL_TAXONOMY_CATALOG, TOOL_TAXONOMY_COMPACT, TOOL_TAXONOMY_FILE_SESSION,
    TOOL_TAXONOMY_LIST_SESSIONS, TOOL_TAXONOMY_UPSERT_FOLDER,
};
use serde_json::{json, Map, Value};

const KNOWLEDGE_SCHEMA_RAW: &str = include_str!("../../../spec/knowledge-v1.schema.json");
const KNOWLEDGE_GOLDEN_RAW: &str = include_str!("../../../spec/fixtures/knowledge_v1_golden.json");

fn resolve_def<'a>(schema: &'a Value, ref_str: &str) -> &'a Value {
    let name = ref_str
        .strip_prefix("#/$defs/")
        .unwrap_or_else(|| panic!("unsupported $ref: {ref_str}"));
    schema["$defs"]
        .get(name)
        .unwrap_or_else(|| panic!("missing $defs/{name} in knowledge-v1.schema.json"))
}

fn validate_against_schema(root: &Value, schema: &Value, value: &Value, path: &str) {
    if let Some(ref_str) = schema.get("$ref").and_then(Value::as_str) {
        let target = resolve_def(root, ref_str);
        validate_against_schema(root, target, value, path);
        return;
    }

    if let Some(expected_const) = schema.get("const") {
        assert_eq!(
            value, expected_const,
            "{path}: expected const {expected_const}, got {value}"
        );
    }

    if let Some(allowed) = schema.get("enum").and_then(Value::as_array) {
        assert!(
            allowed.iter().any(|c| c == value),
            "{path}: value {value} not in enum {allowed:?}"
        );
    }

    if let Some(ty) = schema.get("type") {
        let allowed_types: Vec<&str> = match ty {
            Value::String(s) => vec![s.as_str()],
            Value::Array(arr) => arr.iter().filter_map(Value::as_str).collect(),
            _ => vec![],
        };
        let matches = allowed_types.iter().any(|t| match *t {
            "null" => value.is_null(),
            "boolean" => value.is_boolean(),
            "integer" => value.is_i64() || value.is_u64(),
            "number" => value.is_number(),
            "string" => value.is_string(),
            "array" => value.is_array(),
            "object" => value.is_object(),
            _ => true,
        });
        assert!(
            matches,
            "{path}: value {value} does not match schema type(s) {allowed_types:?}"
        );
    }

    if value.is_null() {
        return;
    }

    if let Some(s) = value.as_str() {
        if let Some(min_len) = schema.get("minLength").and_then(Value::as_u64) {
            assert!(
                (s.chars().count() as u64) >= min_len,
                "{path}: string shorter than minLength {min_len}"
            );
        }
        if let Some(max_len) = schema.get("maxLength").and_then(Value::as_u64) {
            assert!(
                (s.chars().count() as u64) <= max_len,
                "{path}: string longer than maxLength {max_len}"
            );
        }
    }

    if let Some(num) = value.as_i64() {
        if let Some(min) = schema.get("minimum").and_then(Value::as_i64) {
            assert!(num >= min, "{path}: integer {num} < minimum {min}");
        }
        if let Some(max) = schema.get("maximum").and_then(Value::as_i64) {
            assert!(num <= max, "{path}: integer {num} > maximum {max}");
        }
    }

    if let Some(arr) = value.as_array() {
        if let Some(min_items) = schema.get("minItems").and_then(Value::as_u64) {
            assert!(
                (arr.len() as u64) >= min_items,
                "{path}: array len {} < minItems {min_items}",
                arr.len()
            );
        }
        if let Some(max_items) = schema.get("maxItems").and_then(Value::as_u64) {
            assert!(
                (arr.len() as u64) <= max_items,
                "{path}: array len {} > maxItems {max_items}",
                arr.len()
            );
        }
        if let Some(item_schema) = schema.get("items") {
            for (idx, item) in arr.iter().enumerate() {
                validate_against_schema(root, item_schema, item, &format!("{path}[{idx}]"));
            }
        }
    }

    if let Some(obj) = value.as_object() {
        if let Some(required) = schema.get("required").and_then(Value::as_array) {
            for req in required.iter().filter_map(Value::as_str) {
                assert!(
                    obj.contains_key(req),
                    "{path}: missing required field `{req}`"
                );
            }
        }
        let props = schema.get("properties").and_then(Value::as_object);
        let disallow_additional =
            schema.get("additionalProperties").and_then(Value::as_bool) == Some(false);
        for (k, v) in obj {
            if let Some(prop_schema) = props.and_then(|p| p.get(k)) {
                validate_against_schema(root, prop_schema, v, &format!("{path}.{k}"));
            } else if disallow_additional {
                panic!("{path}: unexpected additional property `{k}`");
            }
        }
    }
}

#[test]
fn knowledge_v1_golden_envelopes_cover_all_message_types_and_conform_to_schema() {
    let schema: Value =
        serde_json::from_str(KNOWLEDGE_SCHEMA_RAW).expect("parse knowledge-v1.schema.json");
    let golden: Value =
        serde_json::from_str(KNOWLEDGE_GOLDEN_RAW).expect("parse knowledge_v1_golden.json");

    let expected_types: BTreeSet<&str> = schema["$defs"]["KnowledgeMessageType"]["enum"]
        .as_array()
        .expect("KnowledgeMessageType enum")
        .iter()
        .map(|v| v.as_str().expect("string message type"))
        .collect();
    assert_eq!(expected_types.len(), 7);

    let envelopes = golden["envelopes"].as_array().expect("golden envelopes");
    let mut seen_types = BTreeSet::new();

    for (idx, env) in envelopes.iter().enumerate() {
        let path = format!("envelopes[{idx}]");
        validate_against_schema(&schema, &schema, env, &path);

        let msg_type = env["type"].as_str().expect("envelope.type");
        seen_types.insert(msg_type);

        let payload_def = match msg_type {
            "knowledge.snapshot.req" => "KnowledgeSnapshotRequest",
            "knowledge.snapshot.res" => "KnowledgeSnapshotResponse",
            "knowledge.patches.req" => "KnowledgePatchesRequest",
            "knowledge.patches.res" => "KnowledgePatchesResponse",
            "knowledge.patch.commit.req" => "KnowledgePatchCommitRequest",
            "knowledge.patch.commit.res" => "KnowledgePatchCommitResponse",
            "knowledge.changed" => "KnowledgeChangedEvent",
            other => panic!("unexpected golden envelope type {other}"),
        };
        validate_against_schema(
            &schema,
            &schema["$defs"][payload_def],
            &env["payload"],
            &format!("{path}.payload"),
        );
    }

    assert_eq!(
        seen_types, expected_types,
        "knowledge_v1_golden.json must exercise all 7 canonical knowledge.* message types"
    );
}

#[test]
fn taxonomy_extension_tools_registered_and_validate_arguments() {
    let catalog = standard_extension_tool_catalog();
    let expected_names = [
        TOOL_TAXONOMY_CATALOG,
        TOOL_TAXONOMY_LIST_SESSIONS,
        TOOL_TAXONOMY_FILE_SESSION,
        TOOL_TAXONOMY_UPSERT_FOLDER,
        TOOL_TAXONOMY_COMPACT,
    ];
    let list = taxonomy_extension_tools();
    assert_eq!(list.len(), expected_names.len());

    for name in expected_names {
        let def: &McpToolDefinition = catalog
            .get(name)
            .unwrap_or_else(|| panic!("standard extension catalog missing `{name}`"));
        assert!(!def.description.trim().is_empty());
        let props = def.input_schema["properties"].as_object().unwrap();
        for (prop, prop_schema) in props {
            assert!(
                prop_schema["description"]
                    .as_str()
                    .is_some_and(|s| !s.trim().is_empty()),
                "tool `{name}` property `{prop}` missing description"
            );
        }
    }

    // Read-only vs idempotent-write annotations.
    assert!(catalog[TOOL_TAXONOMY_CATALOG].annotations.read_only_hint);
    assert!(catalog[TOOL_TAXONOMY_LIST_SESSIONS].annotations.read_only_hint);
    assert!(!catalog[TOOL_TAXONOMY_FILE_SESSION].annotations.read_only_hint);
    assert!(catalog[TOOL_TAXONOMY_FILE_SESSION].annotations.idempotent_hint);
    assert!(!catalog[TOOL_TAXONOMY_UPSERT_FOLDER].annotations.read_only_hint);
    assert!(!catalog[TOOL_TAXONOMY_COMPACT].annotations.read_only_hint);

    let as_map = |val: Value| -> Map<String, Value> { val.as_object().unwrap().clone() };

    // Valid calls pass schema validation.
    validate_tool_arguments(
        &catalog[TOOL_TAXONOMY_CATALOG].input_schema,
        &as_map(json!({ "includeArchived": false, "includePruned": false })),
    )
    .expect("valid catalog args");

    validate_tool_arguments(
        &catalog[TOOL_TAXONOMY_LIST_SESSIONS].input_schema,
        &as_map(json!({ "folderId": "fld-sports-tt", "retention": "active", "limit": 25 })),
    )
    .expect("valid list_sessions args");

    validate_tool_arguments(
        &catalog[TOOL_TAXONOMY_FILE_SESSION].input_schema,
        &as_map(json!({
            "sessionId": "sess_bca13bde1ae0e133",
            "sourceNodeId": "dev_pda_android",
            "folderId": "fld-sports-tt",
            "tags": ["table-tennis"],
            "proposeNewTags": ["eatt"],
            "digestSummary": "Booked EATT 1v1 trial with 87.7g Fan A blade."
        })),
    )
    .expect("valid file_session args");

    validate_tool_arguments(
        &catalog[TOOL_TAXONOMY_UPSERT_FOLDER].input_schema,
        &as_map(json!({
            "name": "Sports & Table Tennis",
            "scope": "personalMesh",
            "retention": "active",
            "autoFile": true,
            "radarEligible": true,
            "anchorTags": ["table-tennis"]
        })),
    )
    .expect("valid upsert_folder args");

    validate_tool_arguments(
        &catalog[TOOL_TAXONOMY_COMPACT].input_schema,
        &as_map(json!({
            "mode": "apply",
            "expectedRev": 7,
            "synonymMerges": [
                { "aliasNormalized": "pingpong", "canonicalTagId": "tag-table-tennis", "reason": "synonym" }
            ]
        })),
    )
    .expect("valid compact args");

    // Guardrail rejections: >5 tags, >2 proposeNewTags, invalid compaction mode, missing required sessionId.
    let err_too_many_tags = validate_tool_arguments(
        &catalog[TOOL_TAXONOMY_FILE_SESSION].input_schema,
        &as_map(json!({
            "sessionId": "sess_1",
            "tags": ["t1", "t2", "t3", "t4", "t5", "t6"]
        })),
    )
    .unwrap_err();
    assert_eq!(err_too_many_tags.field, "tags");

    let err_too_many_new_tags = validate_tool_arguments(
        &catalog[TOOL_TAXONOMY_FILE_SESSION].input_schema,
        &as_map(json!({
            "sessionId": "sess_1",
            "proposeNewTags": ["a", "b", "c"]
        })),
    )
    .unwrap_err();
    assert_eq!(err_too_many_new_tags.field, "proposeNewTags");

    let err_missing_session = validate_tool_arguments(
        &catalog[TOOL_TAXONOMY_FILE_SESSION].input_schema,
        &as_map(json!({ "folderId": "fld-1" })),
    )
    .unwrap_err();
    assert_eq!(err_missing_session.field, "sessionId");

    let err_bad_mode = validate_tool_arguments(
        &catalog[TOOL_TAXONOMY_COMPACT].input_schema,
        &as_map(json!({ "mode": "nuke" })),
    )
    .unwrap_err();
    assert_eq!(err_bad_mode.field, "mode");
}
