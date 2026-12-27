//! Deterministic contract test suite for ADR 0016 Stage 1 Unified Knowledge & Session Taxonomy
//! (`spec/knowledge-v1.schema.json`, `spec/fixtures/knowledge_v1_golden.json`, and the 5 opt-in
//! `polyglot_taxonomy_*` standard host extension tools).

mod common;

use std::collections::BTreeSet;

use acpd_core::mcp::{
    standard_extension_tool_catalog, taxonomy_extension_tools, validate_tool_arguments,
    TOOL_TAXONOMY_CATALOG, TOOL_TAXONOMY_COMPACT, TOOL_TAXONOMY_FILE_SESSION,
    TOOL_TAXONOMY_LIST_SESSIONS, TOOL_TAXONOMY_UPSERT_FOLDER,
};
use common::validate_against_schema;
use serde_json::{json, Map, Value};

const KNOWLEDGE_SCHEMA_RAW: &str = include_str!("../../../spec/knowledge-v1.schema.json");
const KNOWLEDGE_GOLDEN_RAW: &str = include_str!("../../../spec/fixtures/knowledge_v1_golden.json");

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
        validate_against_schema(&schema, &schema, env, &path)
            .unwrap_or_else(|err| panic!("golden envelope failed schema validation: {err}"));

        let msg_type = env["type"].as_str().expect("envelope.type");
        seen_types.insert(msg_type);
    }

    assert_eq!(
        seen_types, expected_types,
        "knowledge_v1_golden.json must exercise all 7 canonical knowledge.* message types"
    );

    // Prove `allOf`/`if`/`then` payload routing actually enforces payload schemas.
    let mut bad_env = envelopes[0].clone();
    bad_env["payload"]["unexpectedField"] = json!(true);
    assert!(
        validate_against_schema(&schema, &schema, &bad_env, "bad_env").is_err(),
        "allOf/if/then must reject undeclared payload properties"
    );

    // Snapshot referential integrity: every referenced tag/folder ID exists in the snapshot.
    let snapshot = &envelopes[1]["payload"]["snapshot"];
    let tag_ids: BTreeSet<&str> = snapshot["tags"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["id"].as_str())
        .collect();
    let folder_ids: BTreeSet<&str> = snapshot["folders"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|f| f["id"].as_str())
        .collect();

    for folder in snapshot["folders"].as_array().unwrap() {
        for tag_id in folder["anchorTags"].as_array().unwrap() {
            let tag_id = tag_id.as_str().unwrap();
            assert!(
                tag_ids.contains(tag_id),
                "folder `{}` references unknown anchorTag `{tag_id}`",
                folder["id"]
            );
        }
    }
    for alias in snapshot["aliases"].as_array().unwrap() {
        let canonical = alias["canonicalTagId"].as_str().unwrap();
        assert!(
            tag_ids.contains(canonical),
            "alias `{}` references unknown canonicalTagId `{canonical}`",
            alias["aliasNormalized"]
        );
    }
    for overlay in snapshot["overlays"].as_array().unwrap() {
        if let Some(folder_id) = overlay["folderId"].as_str() {
            assert!(
                folder_ids.contains(folder_id),
                "overlay references unknown folderId `{folder_id}`"
            );
        }
        for tag_id in overlay["topicTags"].as_array().unwrap() {
            let tag_id = tag_id.as_str().unwrap();
            assert!(
                tag_ids.contains(tag_id),
                "overlay references unknown topicTag `{tag_id}`"
            );
        }
    }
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
    assert_eq!(taxonomy_extension_tools().len(), expected_names.len());
    for name in expected_names {
        assert!(
            catalog.contains_key(name),
            "standard extension catalog missing `{name}`"
        );
    }

    // Read-only vs idempotent-write annotations (enforced by router read-only branch guard).
    assert!(catalog[TOOL_TAXONOMY_CATALOG].annotations.read_only_hint);
    assert!(
        catalog[TOOL_TAXONOMY_LIST_SESSIONS]
            .annotations
            .read_only_hint
    );
    assert!(
        !catalog[TOOL_TAXONOMY_FILE_SESSION]
            .annotations
            .read_only_hint
    );
    assert!(
        catalog[TOOL_TAXONOMY_FILE_SESSION]
            .annotations
            .idempotent_hint
    );
    assert!(
        !catalog[TOOL_TAXONOMY_UPSERT_FOLDER]
            .annotations
            .read_only_hint
    );
    assert!(!catalog[TOOL_TAXONOMY_COMPACT].annotations.read_only_hint);

    // `upsert_folder` uses `retention: "archived"` exclusively (no contradictory `archive` bool).
    assert!(
        catalog[TOOL_TAXONOMY_UPSERT_FOLDER].input_schema["properties"]
            .get("archive")
            .is_none()
    );

    let as_map = |val: Value| -> Map<String, Value> { val.as_object().unwrap().clone() };

    // Non-trivial valid nested/enum shapes pass validation.
    validate_tool_arguments(
        &catalog[TOOL_TAXONOMY_FILE_SESSION].input_schema,
        &as_map(json!({
            "sessionId": "sess_example0001",
            "sourceNodeId": "node_mobile_example0002",
            "folderId": "fld-docs-example",
            "tags": ["docs", "api"],
            "proposeNewTags": ["guides"],
            "digestSummary": "Reviewed acme/demo-app API schema guidelines and drafted v1 endpoint examples."
        })),
    )
    .expect("valid file_session args");

    validate_tool_arguments(
        &catalog[TOOL_TAXONOMY_COMPACT].input_schema,
        &as_map(json!({
            "mode": "apply",
            "expectedRev": 7,
            "synonymMerges": [
                { "aliasNormalized": "specs", "canonicalTagId": "tag-docs", "reason": "synonym" }
            ]
        })),
    )
    .expect("valid compact args");

    // Guardrail rejections: >5 tags, >2 proposeNewTags, >140-char digestSummary, missing sessionId, bad mode.
    let err_too_many_tags = validate_tool_arguments(
        &catalog[TOOL_TAXONOMY_FILE_SESSION].input_schema,
        &as_map(json!({
            "sessionId": "sess_example0001",
            "tags": ["t1", "t2", "t3", "t4", "t5", "t6"]
        })),
    )
    .unwrap_err();
    assert_eq!(err_too_many_tags.field, "tags");

    let err_too_many_new_tags = validate_tool_arguments(
        &catalog[TOOL_TAXONOMY_FILE_SESSION].input_schema,
        &as_map(json!({
            "sessionId": "sess_example0001",
            "proposeNewTags": ["a", "b", "c"]
        })),
    )
    .unwrap_err();
    assert_eq!(err_too_many_new_tags.field, "proposeNewTags");

    let err_long_digest = validate_tool_arguments(
        &catalog[TOOL_TAXONOMY_FILE_SESSION].input_schema,
        &as_map(json!({
            "sessionId": "sess_example0001",
            "digestSummary": "x".repeat(141)
        })),
    )
    .unwrap_err();
    assert_eq!(err_long_digest.field, "digestSummary");

    let err_missing_session = validate_tool_arguments(
        &catalog[TOOL_TAXONOMY_FILE_SESSION].input_schema,
        &as_map(json!({ "folderId": "fld-docs-example" })),
    )
    .unwrap_err();
    assert_eq!(err_missing_session.field, "sessionId");

    let err_bad_mode = validate_tool_arguments(
        &catalog[TOOL_TAXONOMY_COMPACT].input_schema,
        &as_map(json!({ "mode": "invalid" })),
    )
    .unwrap_err();
    assert_eq!(err_bad_mode.field, "mode");
}
