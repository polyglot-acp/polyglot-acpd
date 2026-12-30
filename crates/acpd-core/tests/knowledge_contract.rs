//! Deterministic contract test suite for ADR 0016 Stage 1 + Stage 2 Unified Knowledge, Session
//! Taxonomy, and Wave 4B Knowledge Base (`spec/knowledge-v1.schema.json`,
//! `spec/fixtures/knowledge_v1_golden.json`, and the opt-in `polyglot_taxonomy_*` +
//! `polyglot_kb_*` standard host extension tools).

mod common;

use std::collections::{BTreeMap, BTreeSet};

use acpd_core::mcp::{
    kb_extension_tools, standard_extension_tool_catalog, taxonomy_extension_tools,
    validate_tool_arguments, TOOL_KB_CONSOLIDATE, TOOL_KB_CRYSTALLIZE, TOOL_KB_LINK_EDGE,
    TOOL_KB_READ, TOOL_KB_SEARCH, TOOL_TAXONOMY_CATALOG, TOOL_TAXONOMY_COMPACT,
    TOOL_TAXONOMY_FILE_SESSION, TOOL_TAXONOMY_LIST_SESSIONS, TOOL_TAXONOMY_UPSERT_FOLDER,
};
use common::validate_against_schema;
use serde_json::{json, Map, Value};

const KNOWLEDGE_SCHEMA_RAW: &str = include_str!("../../../spec/knowledge-v1.schema.json");
const KNOWLEDGE_GOLDEN_RAW: &str = include_str!("../../../spec/fixtures/knowledge_v1_golden.json");

fn extract_moc_citations(summary: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut rest = summary;
    while let Some(start) = rest.find("[#") {
        let after = &rest[start + 2..];
        let Some(end) = after.find(']') else {
            break;
        };
        let token = &after[..end];
        if !token.is_empty() {
            out.push(token);
        }
        rest = &after[end + 1..];
    }
    out
}

#[test]
// Legacy golden contract test complexity (59/25); split during follow-up refactor.
#[allow(clippy::cognitive_complexity)]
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

    // Stage 1 backward compatibility: snapshots omitting optional Stage 2 `cards` and `edges` remain valid.
    let mut stage1_snap_env = envelopes[1].clone();
    stage1_snap_env["payload"]["snapshot"]
        .as_object_mut()
        .unwrap()
        .remove("cards");
    stage1_snap_env["payload"]["snapshot"]
        .as_object_mut()
        .unwrap()
        .remove("edges");
    validate_against_schema(&schema, &schema, &stage1_snap_env, "stage1_compat_snap")
        .expect("Stage 1 snapshot without cards/edges must stay schema-compatible");

    // Stage 2 referential integrity: cards, anchors, Auto-MOC `[#card_id]` citations, and typed edges.
    let cards = snapshot["cards"]
        .as_array()
        .expect("Stage 2 golden snapshot must include cards");
    let edges = snapshot["edges"]
        .as_array()
        .expect("Stage 2 golden snapshot must include edges");
    assert!(!cards.is_empty(), "golden snapshot cards must be non-empty");
    assert!(!edges.is_empty(), "golden snapshot edges must be non-empty");

    let mut card_kinds: BTreeMap<&str, &str> = BTreeMap::new();
    for card in cards {
        let id = card["id"].as_str().unwrap();
        let kind = card["kind"].as_str().unwrap();
        assert!(
            card_kinds.insert(id, kind).is_none(),
            "duplicate card id `{id}` in golden snapshot"
        );
    }
    assert!(
        card_kinds.values().any(|&k| k == "atomic"),
        "golden snapshot must include at least one atomic KnowledgeCard"
    );
    assert!(
        card_kinds.values().any(|&k| k == "moc"),
        "golden snapshot must include at least one Auto-MOC KnowledgeCard"
    );

    for card in cards {
        let card_id = card["id"].as_str().unwrap();
        let kind = card["kind"].as_str().unwrap();
        if let Some(folder_id) = card["folderId"].as_str() {
            assert!(
                folder_ids.contains(folder_id),
                "card `{card_id}` references unknown folderId `{folder_id}`"
            );
        }
        for tag_id in card["topicTags"].as_array().unwrap() {
            let tag_id = tag_id.as_str().unwrap();
            assert!(
                tag_ids.contains(tag_id),
                "card `{card_id}` references unknown topicTag `{tag_id}`"
            );
        }
        let anchors = card["anchors"].as_array().unwrap();
        if kind == "atomic" {
            assert!(
                !anchors.is_empty(),
                "atomic card `{card_id}` must have at least one SourceAnchor"
            );
        }
        for anchor in anchors {
            assert!(
                !anchor["nodeId"].as_str().unwrap().trim().is_empty(),
                "card `{card_id}` anchor must carry non-empty nodeId"
            );
            assert!(
                !anchor["sessionId"].as_str().unwrap().trim().is_empty(),
                "card `{card_id}` anchor must carry non-empty sessionId"
            );
        }
        if kind == "moc" {
            let summary = card["summary"].as_str().unwrap();
            let bullets: Vec<&str> = summary
                .lines()
                .map(str::trim)
                .filter(|line| line.starts_with("- "))
                .collect();
            assert!(
                !bullets.is_empty(),
                "MOC `{card_id}` summary must include grounded bullet lines"
            );
            for bullet in bullets {
                let citations = extract_moc_citations(bullet);
                assert!(
                    !citations.is_empty(),
                    "MOC `{card_id}` bullet missing [#card_id] citation: {bullet}"
                );
                for cited_id in citations {
                    assert_ne!(
                        cited_id, card_id,
                        "MOC `{card_id}` must not self-cite `[#{cited_id}]`"
                    );
                    assert!(
                        card_kinds.contains_key(cited_id),
                        "MOC `{card_id}` cites unknown card `[#{cited_id}]`"
                    );
                }
            }
        }
    }

    for edge in edges {
        let edge_id = edge["id"].as_str().unwrap();
        let from_id = edge["fromId"].as_str().unwrap();
        let to_id = edge["toId"].as_str().unwrap();
        let edge_kind = edge["kind"].as_str().unwrap();
        assert_ne!(from_id, to_id, "edge `{edge_id}` must not self-loop");
        assert!(
            card_kinds.contains_key(from_id),
            "edge `{edge_id}` references unknown fromId `{from_id}`"
        );
        assert!(
            card_kinds.contains_key(to_id),
            "edge `{edge_id}` references unknown toId `{to_id}`"
        );
        if edge_kind == "belongs_to_moc" {
            assert_eq!(
                card_kinds.get(to_id).copied(),
                Some("moc"),
                "belongs_to_moc edge `{edge_id}` must target a kind=\"moc\" card"
            );
        }
    }

    // Stage 2 patch commit envelope exercises `upsert_card` and `upsert_edge` with valid references.
    let s2_commit = envelopes
        .iter()
        .find(|e| e["id"] == "kb-req-commit-s2-1")
        .expect("golden fixture must include Stage 2 kb-req-commit-s2-1 envelope");
    let s2_ops = s2_commit["payload"]["patch"]["ops"].as_array().unwrap();
    let mut known_cards_after_ops = card_kinds.clone();
    let mut saw_upsert_card = false;
    let mut saw_upsert_edge = false;
    for op in s2_ops {
        match op["op"].as_str().unwrap() {
            "upsert_card" => {
                saw_upsert_card = true;
                let card = &op["card"];
                if let Some(folder_id) = card["folderId"].as_str() {
                    assert!(folder_ids.contains(folder_id));
                }
                for tag_id in card["topicTags"].as_array().unwrap() {
                    assert!(tag_ids.contains(tag_id.as_str().unwrap()));
                }
                known_cards_after_ops
                    .insert(card["id"].as_str().unwrap(), card["kind"].as_str().unwrap());
            }
            "upsert_edge" => {
                saw_upsert_edge = true;
                let edge = &op["edge"];
                let from_id = edge["fromId"].as_str().unwrap();
                let to_id = edge["toId"].as_str().unwrap();
                assert!(known_cards_after_ops.contains_key(from_id));
                assert!(known_cards_after_ops.contains_key(to_id));
            }
            _ => {}
        }
    }
    assert!(
        saw_upsert_card && saw_upsert_edge,
        "kb-req-commit-s2-1 must exercise both upsert_card and upsert_edge Stage 2 patch ops"
    );

    // Stage 2 schema negative checks on KnowledgeCard, KnowledgeEdge, and CurationOp.
    let card_schema = json!({ "$ref": "#/$defs/KnowledgeCard" });
    let edge_schema = json!({ "$ref": "#/$defs/KnowledgeEdge" });
    let op_schema = json!({ "$ref": "#/$defs/CurationOp" });

    // Atomic card with empty anchors[] must be rejected (both explicit and defaulted omitted `kind`);
    // MOC with empty anchors[] is allowed; omitted `kind` with valid anchors passes (`polyglot_core` parity).
    let mut bad_atomic = cards[0].clone();
    bad_atomic["anchors"] = json!([]);
    assert!(
        validate_against_schema(&schema, &card_schema, &bad_atomic, "bad_atomic").is_err(),
        "atomic KnowledgeCard with empty anchors[] must fail schema validation"
    );

    let mut omitted_kind_valid = cards[0].clone();
    omitted_kind_valid.as_object_mut().unwrap().remove("kind");
    validate_against_schema(
        &schema,
        &card_schema,
        &omitted_kind_valid,
        "omitted_kind_valid",
    )
    .expect("KnowledgeCard omitting kind defaults to atomic and must pass with anchors");

    let mut omitted_kind_no_anchors = omitted_kind_valid.clone();
    omitted_kind_no_anchors["anchors"] = json!([]);
    assert!(
        validate_against_schema(
            &schema,
            &card_schema,
            &omitted_kind_no_anchors,
            "omitted_kind_no_anchors"
        )
        .is_err(),
        "KnowledgeCard omitting kind (default atomic) with empty anchors[] must fail validation"
    );

    let mut moc_no_anchors = cards.iter().find(|c| c["kind"] == "moc").unwrap().clone();
    moc_no_anchors["anchors"] = json!([]);
    validate_against_schema(&schema, &card_schema, &moc_no_anchors, "moc_no_anchors")
        .expect("Auto-MOC card may omit direct anchors when grounded via [#card_id] citations");

    let mut bad_card_tags = cards[0].clone();
    bad_card_tags["topicTags"] = json!(["t1", "t2", "t3", "t4", "t5", "t6"]);
    assert!(
        validate_against_schema(&schema, &card_schema, &bad_card_tags, "bad_card_tags").is_err(),
        "KnowledgeCard with >5 topicTags must fail schema validation"
    );

    let mut bad_edge_kind = edges[0].clone();
    bad_edge_kind["kind"] = json!("merges_into");
    assert!(
        validate_against_schema(&schema, &edge_schema, &bad_edge_kind, "bad_edge_kind").is_err(),
        "KnowledgeEdge with invalid kind must fail schema validation"
    );

    for valid_op in [
        json!({ "op": "delete_card", "cardId": "card_example_0003", "reason": "superseded_cleanup" }),
        json!({ "op": "delete_edge", "edgeId": "edge_example_0004" }),
        json!({ "op": "upsert_card", "id": "card_example_0004", "title": "Flat op parity" }),
        json!({ "op": "upsert_edge", "id": "edge_example_0006", "fromId": "card_example_0001", "toId": "card_example_0002", "kind": "related_to" }),
    ] {
        validate_against_schema(&schema, &op_schema, &valid_op, "stage2_curation_op")
            .expect("Stage 2 CurationOp must accept canonical op names");
    }
    assert!(
        validate_against_schema(
            &schema,
            &op_schema,
            &json!({ "op": "unknown_stage2_op" }),
            "bad_op"
        )
        .is_err(),
        "CurationOp must reject undeclared op names"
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

#[test]
fn kb_extension_tools_registered_opt_in_only_and_enforce_bounds() {
    let catalog = standard_extension_tool_catalog();
    let expected_names = [
        TOOL_KB_CRYSTALLIZE,
        TOOL_KB_SEARCH,
        TOOL_KB_READ,
        TOOL_KB_LINK_EDGE,
        TOOL_KB_CONSOLIDATE,
    ];
    let kb_tools = kb_extension_tools();
    assert_eq!(kb_tools.len(), expected_names.len());
    for (tool, expected_name) in kb_tools.iter().zip(expected_names.iter()) {
        assert_eq!(tool.name, *expected_name);
        assert!(
            catalog.contains_key(*expected_name),
            "standard extension catalog missing `{expected_name}`"
        );
    }

    // Read-only vs write annotations (used by PolyglotMcpServer read-only branch guard).
    assert!(catalog[TOOL_KB_SEARCH].annotations.read_only_hint);
    assert!(catalog[TOOL_KB_READ].annotations.read_only_hint);
    assert!(!catalog[TOOL_KB_CRYSTALLIZE].annotations.read_only_hint);
    assert!(catalog[TOOL_KB_CRYSTALLIZE].annotations.idempotent_hint);
    assert!(!catalog[TOOL_KB_LINK_EDGE].annotations.read_only_hint);
    assert!(catalog[TOOL_KB_LINK_EDGE].annotations.idempotent_hint);
    assert!(!catalog[TOOL_KB_CONSOLIDATE].annotations.read_only_hint);
    assert!(catalog[TOOL_KB_CONSOLIDATE].annotations.idempotent_hint);

    let as_map = |val: Value| -> Map<String, Value> { val.as_object().unwrap().clone() };
    let base_anchor =
        || json!([{ "nodeId": "node_desktop_example0001", "sessionId": "sess_example0001" }]);

    // 1. Valid complex arguments across all 5 tools (including anchorless Auto-MOC parity).
    let valid_cases: Vec<(&str, Value)> = vec![
        (
            TOOL_KB_CRYSTALLIZE,
            json!({
                "cardId": "card_example_0001",
                "title": "Require Idempotency-Key header on acme/demo-app write APIs",
                "summary": "All mutating endpoints require Idempotency-Key so retries after 503 never duplicate writes.",
                "entities": ["Idempotency-Key", "HTTP 503", "POST /v1/orders"],
                "topicTags": ["docs", "api"],
                "folderId": "fld-docs-example",
                "anchors": [
                    {
                        "nodeId": "node_mobile_example0002",
                        "sessionId": "sess_example0001",
                        "entryId": "entry_example_0012"
                    },
                    {
                        "nodeId": "node_desktop_example0001",
                        "sessionId": "sess_example0002"
                    }
                ],
                "scope": "acme-demo-v1",
                "userPinned": true,
                "cardKind": "atomic",
                "nodeId": "node_desktop_example0001"
            }),
        ),
        (
            TOOL_KB_CRYSTALLIZE,
            json!({
                "title": "API Design Guidelines — acme/demo-app",
                "summary": "- Require Idempotency-Key [#card_example_0001]",
                "cardKind": "moc",
                "anchors": []
            }),
        ),
        (
            TOOL_KB_SEARCH,
            json!({
                "query": "Idempotency-Key 503",
                "folderId": "fld-docs-example",
                "tags": ["docs", "api"],
                "cardKind": "atomic",
                "includeArchived": false,
                "limit": 20,
                "nodeId": "node_desktop_example0001"
            }),
        ),
        (
            TOOL_KB_READ,
            json!({
                "cardId": "card_example_0001",
                "includeEdges": true,
                "includeAnchors": true,
                "nodeId": "node_desktop_example0001"
            }),
        ),
        (
            TOOL_KB_CONSOLIDATE,
            json!({ "mode": "dry_run", "folderId": "fld-docs-example", "maxCandidates": 8 }),
        ),
        (
            TOOL_KB_CONSOLIDATE,
            json!({
                "mode": "apply",
                "candidateCardIds": ["card_example_0001", "card_example_0002"],
                "expectedRev": 8,
                "maxCandidates": 10,
                "nodeId": "node_desktop_example0001"
            }),
        ),
        (
            TOOL_KB_CONSOLIDATE,
            json!({ "mode": "undo", "patchId": "patch-kb-9" }),
        ),
    ];
    for (tool, args) in valid_cases {
        validate_tool_arguments(&catalog[tool].input_schema, &as_map(args))
            .unwrap_or_else(|e| panic!("valid `{tool}` args failed: {e}"));
    }

    for edge_type in ["belongs_to_moc", "related_to", "supersedes", "contradicts"] {
        validate_tool_arguments(
            &catalog[TOOL_KB_LINK_EDGE].input_schema,
            &as_map(json!({
                "fromCardId": "card_example_0001",
                "toCardId": "moc_example_0001",
                "edgeType": edge_type,
                "scope": "acme-demo-v1",
                "reason": "verified during API review",
                "remove": false,
                "nodeId": "node_desktop_example0001"
            })),
        )
        .unwrap_or_else(|e| panic!("valid link_edge ({edge_type}) failed: {e}"));
    }

    // 2. Table-driven boundary & contract rejections across all 5 tools.
    let too_many_entities: Vec<String> = (0..33).map(|i| format!("sym_{i}")).collect();
    let too_many_anchors: Vec<Value> = (0..25)
        .map(|i| json!({ "nodeId": "node_desktop_example0001", "sessionId": format!("sess_{i}") }))
        .collect();
    let too_many_candidates: Vec<String> = (0..26).map(|i| format!("card_{i}")).collect();

    let invalid_cases: Vec<(&str, Value, &str)> = vec![
        // Required fields
        (
            TOOL_KB_CRYSTALLIZE,
            json!({ "summary": "Body", "anchors": base_anchor() }),
            "title",
        ),
        (
            TOOL_KB_CRYSTALLIZE,
            json!({ "title": "H", "summary": "Body", "anchors": [{ "nodeId": "node_desktop_example0001" }] }),
            "anchors[0].sessionId",
        ),
        (TOOL_KB_READ, json!({}), "cardId"),
        (
            TOOL_KB_LINK_EDGE,
            json!({ "fromCardId": "card_example_0001", "toCardId": "moc_example_0001" }),
            "edgeType",
        ),
        (TOOL_KB_CONSOLIDATE, json!({}), "mode"),
        // maxLength / minItems / maxItems / minimum / maximum
        (
            TOOL_KB_CRYSTALLIZE,
            json!({ "title": "t".repeat(161), "summary": "Body", "anchors": base_anchor() }),
            "title",
        ),
        (
            TOOL_KB_CRYSTALLIZE,
            json!({ "title": "H", "summary": "s".repeat(4001), "anchors": base_anchor() }),
            "summary",
        ),
        (
            TOOL_KB_CRYSTALLIZE,
            json!({ "title": "H", "summary": "Body", "topicTags": ["t1", "t2", "t3", "t4", "t5", "t6"], "anchors": base_anchor() }),
            "topicTags",
        ),
        (
            TOOL_KB_CRYSTALLIZE,
            json!({ "title": "H", "summary": "Body", "entities": too_many_entities, "anchors": base_anchor() }),
            "entities",
        ),
        (
            TOOL_KB_CRYSTALLIZE,
            json!({ "title": "H", "summary": "Body", "anchors": too_many_anchors }),
            "anchors",
        ),
        (TOOL_KB_SEARCH, json!({ "query": "q".repeat(513) }), "query"),
        (
            TOOL_KB_SEARCH,
            json!({ "tags": ["t1", "t2", "t3", "t4", "t5", "t6"] }),
            "tags",
        ),
        (TOOL_KB_SEARCH, json!({ "limit": 0 }), "limit"),
        (TOOL_KB_SEARCH, json!({ "limit": 51 }), "limit"),
        (
            TOOL_KB_LINK_EDGE,
            json!({ "fromCardId": "c1", "toCardId": "c2", "edgeType": "related_to", "reason": "r".repeat(281) }),
            "reason",
        ),
        (
            TOOL_KB_CONSOLIDATE,
            json!({ "mode": "dry_run", "candidateCardIds": [] }),
            "candidateCardIds",
        ),
        (
            TOOL_KB_CONSOLIDATE,
            json!({ "mode": "dry_run", "candidateCardIds": too_many_candidates }),
            "candidateCardIds",
        ),
        (
            TOOL_KB_CONSOLIDATE,
            json!({ "mode": "dry_run", "maxCandidates": 26 }),
            "maxCandidates",
        ),
        (
            TOOL_KB_CONSOLIDATE,
            json!({ "mode": "apply", "expectedRev": -1 }),
            "expectedRev",
        ),
        // Invalid enums (including camelCase `dryRun` rejected on Stage 2 consolidate)
        (
            TOOL_KB_CRYSTALLIZE,
            json!({ "title": "H", "summary": "Body", "cardKind": "note", "anchors": base_anchor() }),
            "cardKind",
        ),
        (
            TOOL_KB_LINK_EDGE,
            json!({ "fromCardId": "c1", "toCardId": "c2", "edgeType": "merges" }),
            "edgeType",
        ),
        (TOOL_KB_CONSOLIDATE, json!({ "mode": "dryRun" }), "mode"),
        // additionalProperties: false (nested anchor object & top-level)
        (
            TOOL_KB_CRYSTALLIZE,
            json!({ "title": "H", "summary": "Body", "anchors": [{ "nodeId": "n1", "sessionId": "s1", "unexpected": true }] }),
            "anchors[0].unexpected",
        ),
        (
            TOOL_KB_READ,
            json!({ "cardId": "card_example_0001", "extraKey": null }),
            "extraKey",
        ),
    ];

    for (tool, args, expected_field) in invalid_cases {
        let err = validate_tool_arguments(&catalog[tool].input_schema, &as_map(args))
            .expect_err(&format!("`{tool}` should reject `{expected_field}`"));
        assert_eq!(
            err.field, expected_field,
            "`{tool}` rejected wrong field: {err}"
        );
    }
}
