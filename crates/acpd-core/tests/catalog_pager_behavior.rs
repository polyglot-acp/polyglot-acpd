//! Observable-behavior contract tests for ADR 0007 Catalog/Detail separation,
//! 256 KiB envelope-inclusive pagination, UTF-8 char-boundary slicing, running-entry
//! replacement semantics, and paginated approvals.

use std::collections::BTreeMap;

use acpd_core::acp::{ContentBlock, PermissionOption, ToolCallContent, ToolCallStatus};
use acpd_core::catalog_pager::{
    resolve_entry_asset, CatalogProjectionState, DetailSourceRef, EnvelopeShell,
};
use acpd_core::hub::{
    ApprovalKind, ApprovalRequestedEvent, CatalogEntry, CatalogPageCursor, DetailKind,
    DetailPageCursor, DetailPageItem, DetailTarget, PendingPermissionPayload, SessionSnapshotEvent,
    SessionUsage, SteerPhase, TranscriptEntry, MAX_WIRE_PAGE_BYTES,
};
use acpd_core::reducer::SessionState;
use acpd_core::transfer::{base64_decode_streaming, base64_encode, sha256_bytes_hex};
use serde_json::{json, Value};

mod common;
use common::validate_against_schema;

const HUB_SCHEMA_RAW: &str = include_str!("../../../spec/hub-protocol-v1.schema.json");

fn load_schema() -> Value {
    serde_json::from_str(HUB_SCHEMA_RAW).expect("valid hub-protocol-v1.schema.json")
}

fn validate_envelope_strict(schema: &Value, env: &acpd_core::hub::Envelope) {
    let encoded = serde_json::to_vec(env).expect("serialize envelope");
    assert!(
        encoded.len() <= MAX_WIRE_PAGE_BYTES,
        "wire envelope {} exceeded 256 KiB ceiling: {} bytes",
        env.message_type,
        encoded.len()
    );
    let val: Value = serde_json::from_slice(&encoded).expect("parse envelope json");
    if let Err(err) = validate_against_schema(schema, schema, &val, "$") {
        panic!(
            "envelope {} failed hub-protocol-v1.schema.json validation:\n{err}",
            env.message_type
        );
    }
}

fn make_shell(msg_type: &str, id: &str, corr: Option<&str>) -> EnvelopeShell {
    EnvelopeShell {
        id: id.to_string(),
        message_type: msg_type.to_string(),
        timestamp: "2026-12-30T10:00:00Z".to_string(),
        node_id: Some("node-synth-1".to_string()),
        correlation_id: corr.map(ToOwned::to_owned),
    }
}

fn make_snapshot(session_id: &str, entries: Vec<TranscriptEntry>) -> SessionSnapshotEvent {
    let mut state = SessionState::new(
        session_id.to_string(),
        Some("node-synth-1".to_string()),
        None,
        "/tmp/synthetic-workspace".to_string(),
        "agy".to_string(),
        "Synthetic Session".to_string(),
        "2026-12-30T09:00:00Z",
    );
    state.header.entry_count = entries.len() as u64;
    SessionSnapshotEvent {
        header: state.header,
        seq: entries.len() as u64,
        acp_session_id: None,
        provider_affinities: BTreeMap::new(),
        mainline_epoch: 0,
        side_branches: Vec::new(),
        branch_handles: Vec::new(),
        entries,
        plan: Vec::new(),
        goal: None,
        usage: Some(SessionUsage::default()),
        config_options: Vec::new(),
        available_commands: Vec::new(),
        pending_approvals: Vec::new(),
        queued_prompts: Vec::new(),
        is_queue_paused: false,
        queue_pause_reason: None,
        steer_phase: SteerPhase::Idle,
        steer_buffer: Vec::new(),
        background_tasks: Vec::new(),
        subagents: Vec::new(),
        bypass_permissions: false,
    }
}

fn synthetic_image_bytes(seed: u8, size: usize) -> Vec<u8> {
    let mut bytes = vec![0u8; size];
    // Synthetic PNG header magic followed by deterministic pattern.
    let header = [0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A];
    bytes[..header.len()].copy_from_slice(&header);
    for (i, b) in bytes.iter_mut().enumerate().skip(header.len()) {
        *b = seed.wrapping_add((i % 251) as u8);
    }
    bytes
}

#[test]
fn three_5mib_image_session_stays_under_256kib_per_frame_with_exact_raw_output_dedup() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-synth-img");
    let sid = "sess-synth-images";

    let mut entries = Vec::new();
    let mut expected_images: Vec<(String, Vec<u8>, String)> = Vec::new();

    for i in 0..3u8 {
        let raw_bytes = synthetic_image_bytes(i + 1, 5 * 1024 * 1024);
        let sha = sha256_bytes_hex(&raw_bytes);
        let b64 = base64_encode(&raw_bytes);
        let entry_id = format!("tc-img-{i}");
        entries.push(TranscriptEntry::ToolCall {
            id: entry_id.clone(),
            timestamp: format!("2026-12-30T10:00:0{i}Z"),
            tool_call_id: format!("call-img-{i}"),
            title: format!("Generate synthetic image {i}"),
            kind: Some("other".to_string()),
            status: ToolCallStatus::Completed,
            content: vec![ToolCallContent::Content {
                content: ContentBlock::Image {
                    data: b64.clone(),
                    mime_type: "image/png".to_string(),
                    uri: None,
                },
            }],
            locations: Vec::new(),
            raw_input: Some(json!({ "prompt": format!("synthetic prompt {i}") })),
            raw_output: Some(json!({
                "status": "ok",
                "imageData": b64,
                "caption": format!("synthetic caption {i}")
            })),
            agent_id: Some("agy".to_string()),
            branch_id: None,
            subagent_id: None,
            detached: false,
            detached_at_epoch: None,
            turn_meta: None,
        });
        expected_images.push((entry_id, raw_bytes, sha));
    }

    let snap = make_snapshot(sid, entries.clone());
    let snap_shell = make_shell("session.snapshot", "snap-img-1", Some("sub-1"));
    let cat_snap = projector
        .build_catalog_snapshot(&snap, &snap_shell)
        .expect("build catalog snapshot");
    let snap_env = snap_shell.wrap(&cat_snap);
    validate_envelope_strict(&schema, &snap_env);

    // Every image entry must be present in the compact catalog without any base64 payload.
    assert_eq!(cat_snap.entries.len(), 3);
    assert!(!cat_snap.has_more_before);
    let snap_json = serde_json::to_string(&snap_env).unwrap();
    assert!(
        snap_json.len() <= MAX_WIRE_PAGE_BYTES,
        "first-screen snapshot must be <= 256 KiB, got {}",
        snap_json.len()
    );
    for cat_entry in &cat_snap.entries {
        match cat_entry {
            CatalogEntry::ToolCall { details, .. } => {
                let img_summary = details
                    .iter()
                    .find(|d| d.kind == DetailKind::Image)
                    .expect("image detail summary");
                assert_eq!(img_summary.byte_size, 5 * 1024 * 1024);
                assert_eq!(img_summary.count, 1);
            }
            other => panic!("expected tool_call catalog entry, got {other:?}"),
        }
    }

    // Pull detail for each image tool call: every frame <= 256 KiB, rawOutput deduped to
    // {"$polyglotAssetRef":"img-0"}, Image item carries EntryAssetSource pointer (zero base64).
    for (idx, (entry_id, raw_bytes, expected_sha)) in expected_images.iter().enumerate() {
        let target = DetailTarget::Entry {
            entry_id: entry_id.clone(),
            trace_entry_id: None,
        };
        let detail_shell = make_shell(
            "session.entry.detail.result",
            &format!("det-{idx}"),
            Some(&format!("req-{idx}")),
        );
        let detail = projector
            .build_entry_detail_page(
                sid,
                &target,
                DetailSourceRef::Entry {
                    entry: &entries[idx],
                    entry_id,
                    trace_entry_id: None,
                },
                None,
                None,
                None,
                &detail_shell,
            )
            .expect("detail page");
        let detail_env = detail_shell.wrap(&detail);
        validate_envelope_strict(&schema, &detail_env);

        let mut saw_deduped_output = false;
        let mut saw_image_pointer = false;
        for item in &detail.items {
            match item {
                DetailPageItem::ToolOutput { data, .. } => {
                    let parsed: Value = serde_json::from_str(data).expect("valid json rawOutput");
                    assert_eq!(parsed["imageData"]["$polyglotAssetRef"], "img-0");
                    assert_eq!(parsed["status"], "ok");
                    saw_deduped_output = true;
                }
                DetailPageItem::Image {
                    asset_id,
                    mime_type,
                    byte_size,
                    source,
                    ..
                } => {
                    assert_eq!(asset_id, "img-0");
                    assert_eq!(mime_type, "image/png");
                    assert_eq!(*byte_size, 5 * 1024 * 1024);
                    assert_eq!(source.kind, "entry_asset");
                    assert_eq!(source.session_id, sid);
                    assert_eq!(source.entry_id, *entry_id);
                    assert_eq!(source.asset_id, "img-0");
                    saw_image_pointer = true;
                }
                _ => {}
            }
        }
        assert!(saw_deduped_output, "expected exact-match deduped rawOutput");
        assert!(saw_image_pointer, "expected Image pointer item");

        // Resolve & streaming-decode the 5 MiB binary asset in 64 KiB chunks.
        let asset = resolve_entry_asset(&entries[idx], "img-0").expect("resolve entry asset");
        assert_eq!(asset.byte_size, 5 * 1024 * 1024);
        assert_eq!(asset.sha256, *expected_sha);
        let mut decoded = Vec::with_capacity(raw_bytes.len());
        let mut max_chunk = 0usize;
        let count = base64_decode_streaming(&asset.base64_data, 64 * 1024, |chunk| {
            max_chunk = max_chunk.max(chunk.len());
            decoded.extend_from_slice(chunk);
            Ok::<(), &'static str>(())
        })
        .expect("streaming decode");
        assert_eq!(count, 5 * 1024 * 1024);
        assert!(max_chunk <= 64 * 1024);
        assert_eq!(decoded, *raw_bytes);
    }
}

#[test]
fn continuous_reverse_pagination_preserves_order_and_multibyte_utf8_boundaries_losslessly() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-synth-utf8");
    let sid = "sess-synth-utf8";

    // Build > 600 KiB multi-byte UTF-8 text mixing 3-byte CJK and 4-byte emoji characters.
    let unit = "测试多字节边界🚀✨"; // 29 UTF-8 bytes, 9 scalar values
    let huge_assistant_text = unit.repeat(22_000); // ~638 KiB
    let huge_user_text = "用户输入中文段落🌟".repeat(12_000); // ~336 KiB

    let entries = vec![
        TranscriptEntry::UserPrompt {
            id: "u-0".to_string(),
            timestamp: "2026-12-30T10:00:00Z".to_string(),
            text: "short first prompt".to_string(),
            attachments: Vec::new(),
            invoked_skill_label: None,
            compat_notice: None,
            is_steered: false,
            source_session_id: None,
            source_session_title: None,
            delegation_depth: None,
            sender_device_name: None,
            branch_id: None,
            detached: false,
            detached_at_epoch: None,
            turn_meta: None,
        },
        TranscriptEntry::AssistantMessage {
            id: "a-1".to_string(),
            timestamp: "2026-12-30T10:00:01Z".to_string(),
            text: huge_assistant_text.clone(),
            is_streaming: false,
            message_id: None,
            agent_id: Some("agy".to_string()),
            model_id: None,
            model_label: None,
            turn_usage: None,
            turn_duration_ms: Some(400),
            branch_id: None,
            subagent_id: None,
            detached: false,
            detached_at_epoch: None,
            summary_of_branch_id: None,
            landed_by: None,
            merge_group_id: None,
            landed_trace: Vec::new(),
            turn_meta: None,
        },
        TranscriptEntry::UserPrompt {
            id: "u-2".to_string(),
            timestamp: "2026-12-30T10:00:02Z".to_string(),
            text: huge_user_text.clone(),
            attachments: Vec::new(),
            invoked_skill_label: None,
            compat_notice: None,
            is_steered: false,
            source_session_id: None,
            source_session_title: None,
            delegation_depth: None,
            sender_device_name: None,
            branch_id: None,
            detached: false,
            detached_at_epoch: None,
            turn_meta: None,
        },
        TranscriptEntry::AssistantMessage {
            id: "a-3".to_string(),
            timestamp: "2026-12-30T10:00:03Z".to_string(),
            text: "short final reply".to_string(),
            is_streaming: false,
            message_id: None,
            agent_id: Some("agy".to_string()),
            model_id: None,
            model_label: None,
            turn_usage: None,
            turn_duration_ms: Some(50),
            branch_id: None,
            subagent_id: None,
            detached: false,
            detached_at_epoch: None,
            summary_of_branch_id: None,
            landed_by: None,
            merge_group_id: None,
            landed_trace: Vec::new(),
            turn_meta: None,
        },
    ];

    let snap = make_snapshot(sid, entries.clone());
    let snap_shell = make_shell("session.snapshot", "snap-utf8", Some("sub-utf8"));
    let cat_snap = projector
        .build_catalog_snapshot(&snap, &snap_shell)
        .expect("snapshot");
    validate_envelope_strict(&schema, &snap_shell.wrap(&cat_snap));

    // Collect every slice received across snapshot + paginated history backward to the beginning.
    type SliceBucket = (String, Vec<(u64, String, u64)>);
    let mut slices_by_seq: BTreeMap<u64, SliceBucket> = BTreeMap::new();
    let mut ingest = |page_entries: &[CatalogEntry]| {
        for e in page_entries {
            match e {
                CatalogEntry::UserPrompt {
                    id,
                    seq,
                    text,
                    text_slice,
                    ..
                }
                | CatalogEntry::AssistantMessage {
                    id,
                    seq,
                    text,
                    text_slice,
                    ..
                } => {
                    assert_eq!(text.len() as u64, text_slice.length_bytes);
                    let entry = slices_by_seq
                        .entry(*seq)
                        .or_insert_with(|| (id.clone(), Vec::new()));
                    assert_eq!(entry.0, *id);
                    entry.1.push((
                        text_slice.offset_bytes,
                        text.clone(),
                        text_slice.total_bytes,
                    ));
                }
                other => panic!("unexpected entry kind: {other:?}"),
            }
        }
    };

    ingest(&cat_snap.entries);
    let mut has_more = cat_snap.has_more_before;
    let mut cursor: Option<CatalogPageCursor> = cat_snap.next_before_cursor.clone();
    let mut page_count = 0usize;

    while has_more {
        page_count += 1;
        assert!(page_count <= 32, "pagination must terminate cleanly");
        let cur = cursor.as_ref().expect("cursor when hasMoreBefore=true");
        let shell = make_shell(
            "session.entries.page.result",
            &format!("pg-{page_count}"),
            Some(&format!("pg-req-{page_count}")),
        );
        let page = projector
            .build_catalog_entries_page(sid, &entries, Some(cur), Some(80), &shell)
            .expect("entries page");
        validate_envelope_strict(&schema, &shell.wrap(&page));
        ingest(&page.entries);
        has_more = page.has_more_before;
        cursor = page.next_before_cursor;
    }

    assert!(
        page_count >= 4,
        "multi-page prose should span multiple 256 KiB pages"
    );
    assert_eq!(
        slices_by_seq.len(),
        4,
        "zero omissions across all 4 entries"
    );

    // Reassemble each entry's byte slices and assert zero gaps, zero overlaps, exact match.
    let expected = [
        (0u64, "u-0", "short first prompt".to_string()),
        (1u64, "a-1", huge_assistant_text),
        (2u64, "u-2", huge_user_text),
        (3u64, "a-3", "short final reply".to_string()),
    ];
    for (seq, expected_id, expected_text) in expected {
        let (got_id, mut parts) = slices_by_seq.remove(&seq).expect("entry present");
        assert_eq!(got_id, expected_id);
        parts.sort_by_key(|(off, _, _)| *off);
        let mut cursor_off = 0u64;
        let mut rebuilt = String::new();
        for (off, chunk, total) in parts {
            assert_eq!(
                off, cursor_off,
                "no gap or duplicate slice for {expected_id}"
            );
            assert_eq!(total, expected_text.len() as u64);
            rebuilt.push_str(&chunk);
            cursor_off += chunk.len() as u64;
        }
        assert_eq!(cursor_off, expected_text.len() as u64);
        assert_eq!(rebuilt, expected_text);
    }
}

#[test]
fn running_entry_prefix_append_vs_full_replacement_vs_restructure_and_not_modified() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-synth-run");
    let sid = "sess-synth-run";
    let eid = "tc-run-1";
    let target = DetailTarget::Entry {
        entry_id: eid.to_string(),
        trace_entry_id: None,
    };

    // 1. Running tool call starts with initial output.
    let mut entry = TranscriptEntry::ToolCall {
        id: eid.to_string(),
        timestamp: "2026-12-30T10:00:00Z".to_string(),
        tool_call_id: "call-run-1".to_string(),
        title: "Running build".to_string(),
        kind: Some("execute".to_string()),
        status: ToolCallStatus::InProgress,
        content: Vec::new(),
        locations: Vec::new(),
        raw_input: None,
        raw_output: Some(json!("line-1\n")),
        agent_id: Some("agy".to_string()),
        branch_id: None,
        subagent_id: None,
        detached: false,
        detached_at_epoch: None,
        turn_meta: None,
    };

    let shell1 = make_shell("session.entry.detail.result", "r1", Some("c1"));
    let res1 = projector
        .build_entry_detail_page(
            sid,
            &target,
            DetailSourceRef::Entry {
                entry: &entry,
                entry_id: eid,
                trace_entry_id: None,
            },
            None,
            None,
            None,
            &shell1,
        )
        .expect("page 1");
    validate_envelope_strict(&schema, &shell1.wrap(&res1));
    assert!(!res1.not_modified);
    assert!(!res1.reset_to_start);
    let (gen1, len1) = match &res1.items[0] {
        DetailPageItem::ToolOutput {
            part_generation,
            data,
            replaced,
            ..
        } => {
            assert!(!replaced);
            assert_eq!(data, "line-1\n");
            (part_generation.clone(), data.len() as u64)
        }
        other => panic!("expected tool_output, got {other:?}"),
    };

    // 1b. Conditional poll with matching detailTag returns notModified: true, items: [].
    let shell_nm = make_shell("session.entry.detail.result", "r1b", Some("c1b"));
    let res_nm = projector
        .build_entry_detail_page(
            sid,
            &target,
            DetailSourceRef::Entry {
                entry: &entry,
                entry_id: eid,
                trace_entry_id: None,
            },
            None,
            None,
            Some(&res1.detail_tag),
            &shell_nm,
        )
        .expect("not modified");
    validate_envelope_strict(&schema, &shell_nm.wrap(&res_nm));
    assert!(res_nm.not_modified);
    assert!(res_nm.items.is_empty());

    // 2. Prefix-preserving append: partGeneration stays identical, cursor resumes from len1.
    if let TranscriptEntry::ToolCall { raw_output, .. } = &mut entry {
        *raw_output = Some(json!("line-1\nline-2\n"));
    }
    let shell2 = make_shell("session.entry.detail.result", "r2", Some("c2"));
    let res2 = projector
        .build_entry_detail_page(
            sid,
            &target,
            DetailSourceRef::Entry {
                entry: &entry,
                entry_id: eid,
                trace_entry_id: None,
            },
            None,
            Some(&DetailPageCursor {
                part_index: 0,
                part_generation: gen1.clone(),
                byte_offset: len1,
            }),
            None,
            &shell2,
        )
        .expect("append resume");
    validate_envelope_strict(&schema, &shell2.wrap(&res2));
    assert_ne!(res2.detail_tag, res1.detail_tag);
    assert!(!res2.reset_to_start);
    match &res2.items[0] {
        DetailPageItem::ToolOutput {
            part_generation,
            data,
            replaced,
            slice,
            ..
        } => {
            assert_eq!(
                part_generation, &gen1,
                "prefix append must preserve partGeneration"
            );
            assert!(!replaced);
            assert_eq!(data, "line-2\n");
            assert_eq!(slice.offset_bytes, len1);
        }
        other => panic!("expected tool_output, got {other:?}"),
    }

    // 3. Non-prefix full replacement: partGeneration rotates and stale cursor restarts at 0 with replaced: true.
    if let TranscriptEntry::ToolCall { raw_output, .. } = &mut entry {
        *raw_output = Some(json!("ENTIRE OUTPUT REPLACED\n"));
    }
    let shell3 = make_shell("session.entry.detail.result", "r3", Some("c3"));
    let res3 = projector
        .build_entry_detail_page(
            sid,
            &target,
            DetailSourceRef::Entry {
                entry: &entry,
                entry_id: eid,
                trace_entry_id: None,
            },
            None,
            Some(&DetailPageCursor {
                part_index: 0,
                part_generation: gen1.clone(),
                byte_offset: len1,
            }),
            None,
            &shell3,
        )
        .expect("full replacement");
    validate_envelope_strict(&schema, &shell3.wrap(&res3));
    assert!(!res3.reset_to_start);
    let gen3 = match &res3.items[0] {
        DetailPageItem::ToolOutput {
            part_generation,
            data,
            replaced,
            slice,
            ..
        } => {
            assert_ne!(
                part_generation, &gen1,
                "full replacement must rotate partGeneration"
            );
            assert!(*replaced, "stale partGeneration must signal replaced: true");
            assert_eq!(slice.offset_bytes, 0);
            assert_eq!(data, "ENTIRE OUTPUT REPLACED\n");
            part_generation.clone()
        }
        other => panic!("expected tool_output, got {other:?}"),
    };

    // 4. Part-list restructure (rawInput inserted at index 0 shifts tool_output to index 1):
    // stale cursor at partIndex=0 triggers resetToStart: true from (0, 0).
    if let TranscriptEntry::ToolCall { raw_input, .. } = &mut entry {
        *raw_input = Some(json!({ "cmd": "cargo test" }));
    }
    let shell4 = make_shell("session.entry.detail.result", "r4", Some("c4"));
    let res4 = projector
        .build_entry_detail_page(
            sid,
            &target,
            DetailSourceRef::Entry {
                entry: &entry,
                entry_id: eid,
                trace_entry_id: None,
            },
            None,
            Some(&DetailPageCursor {
                part_index: 0,
                part_generation: gen3,
                byte_offset: 5,
            }),
            None,
            &shell4,
        )
        .expect("restructure reset");
    validate_envelope_strict(&schema, &shell4.wrap(&res4));
    assert!(
        res4.reset_to_start,
        "part-list restructure must signal resetToStart: true"
    );
    assert!(matches!(
        res4.items[0],
        DetailPageItem::ToolInput { part_index: 0, .. }
    ));

    // 5. Restart safety: two independent projectors with distinct boot_ids produce distinct
    // opaque detailTags for running entries, but identical content-hash tags once settled.
    let mut proj_a = CatalogProjectionState::with_boot_id("boot-A");
    let mut proj_b = CatalogProjectionState::with_boot_id("boot-B");
    let cat_a = proj_a.project_entry(sid, &entry, 0);
    let cat_b = proj_b.project_entry(sid, &entry, 0);
    let (tag_a, tag_b) = match (&cat_a, &cat_b) {
        (
            CatalogEntry::ToolCall { detail_tag: a, .. },
            CatalogEntry::ToolCall { detail_tag: b, .. },
        ) => (a, b),
        _ => panic!("expected tool_call"),
    };
    assert_ne!(tag_a, tag_b, "running entries must incorporate boot_id");

    if let TranscriptEntry::ToolCall { status, .. } = &mut entry {
        *status = ToolCallStatus::Completed;
    }
    let settled_a = proj_a.project_entry(sid, &entry, 0);
    let settled_b = proj_b.project_entry(sid, &entry, 0);
    let (stag_a, stag_b) = match (&settled_a, &settled_b) {
        (
            CatalogEntry::ToolCall { detail_tag: a, .. },
            CatalogEntry::ToolCall { detail_tag: b, .. },
        ) => (a, b),
        _ => panic!("expected tool_call"),
    };
    assert_eq!(
        stag_a, stag_b,
        "settled entries must share deterministic content hash"
    );
    assert!(stag_a.starts_with("sha256:"));
}

#[test]
fn oversized_approval_inlines_page_one_and_paginates_remainder_by_approval_id() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-synth-appr");
    let sid = "sess-synth-appr";
    let huge_script = "echo '安全审核参数校验🚀'\n".repeat(15_000); // ~480 KiB UTF-8

    let approval = ApprovalRequestedEvent {
        approval_id: "appr-oversized-1".to_string(),
        node_id: Some("node-synth-1".to_string()),
        session_id: sid.to_string(),
        branch_id: None,
        kind: ApprovalKind::Permission,
        received_at: "2026-12-30T10:00:00Z".to_string(),
        expires_at: None,
        permission: Some(PendingPermissionPayload {
            tool_call_id: Some("call-appr-1".to_string()),
            tool_name: Some("run_command".to_string()),
            title: Some("Run large migration script".to_string()),
            kind: Some("execute".to_string()),
            command_preview: Some("echo '...'".to_string()),
            tool_call: json!({
                "toolCallId": "call-appr-1",
                "title": "Run large migration script",
                "kind": "execute",
                "rawInput": { "command": huge_script }
            }),
            options: vec![
                PermissionOption {
                    option_id: "allow_once".to_string(),
                    name: "Allow Once".to_string(),
                    kind: "allow_once".to_string(),
                },
                PermissionOption {
                    option_id: "reject_once".to_string(),
                    name: "Reject".to_string(),
                    kind: "reject_once".to_string(),
                },
            ],
        }),
        question: None,
    };

    let appr_shell = make_shell("approval.requested", "appr-env-1", None);
    let paginated = projector
        .build_paginated_approval_requested(&approval, &appr_shell)
        .expect("paginate approval");
    let appr_env = appr_shell.wrap(&paginated);
    validate_envelope_strict(&schema, &appr_env);

    let perm = paginated.permission.expect("permission payload");
    assert_eq!(
        perm.options.len(),
        2,
        "approval decision options always preserved"
    );
    assert!(
        perm.has_more_detail,
        "oversized approval must indicate remaining pages"
    );
    let mut cursor = perm.next_detail_cursor.clone();
    let mut rebuilt = String::new();
    for item in &perm.inline_detail {
        if let DetailPageItem::ToolInput { data, .. } = item {
            rebuilt.push_str(data);
        }
    }

    let mut pages = 0usize;
    while let Some(cur) = cursor {
        pages += 1;
        assert!(pages <= 16);
        let det_shell = make_shell(
            "session.entry.detail.result",
            &format!("appr-det-{pages}"),
            Some(&format!("appr-req-{pages}")),
        );
        let target = DetailTarget::Approval {
            approval_id: approval.approval_id.clone(),
        };
        let res = projector
            .build_entry_detail_page(
                sid,
                &target,
                DetailSourceRef::Approval(&approval),
                None,
                Some(&cur),
                None,
                &det_shell,
            )
            .expect("approval detail page");
        validate_envelope_strict(&schema, &det_shell.wrap(&res));
        for item in &res.items {
            if let DetailPageItem::ToolInput { data, .. } = item {
                rebuilt.push_str(data);
            }
        }
        cursor = res.next_cursor;
    }

    assert!(pages >= 1);
    let parsed: Value = serde_json::from_str(&rebuilt).expect("lossless reassembled json");
    assert_eq!(parsed["command"], huge_script);
}

#[test]
fn portal_projection_and_multibyte_diff_detail_pagination_work_end_to_end() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-synth-portal");
    let sid = "sess-synth-portal";

    let portal_entry = TranscriptEntry::ToolCall {
        id: "tc-portal-1".to_string(),
        timestamp: "2026-12-30T10:00:00Z".to_string(),
        tool_call_id: "call-portal-1".to_string(),
        title: "polyglot_send_to_session".to_string(),
        kind: Some("execute".to_string()),
        status: ToolCallStatus::Completed,
        content: Vec::new(),
        locations: Vec::new(),
        raw_input: Some(json!({
            "ToolName": "polyglot_send_to_session",
            "Arguments": {
                "sessionId": "sess-target-99",
                "nodeId": "node-remote-2",
                "prompt": "ping"
            }
        })),
        raw_output: Some(json!({
            "ok": true,
            "status": "dispatched",
            "sessionId": "sess-target-99",
            "nodeId": "node-remote-2",
            "title": "Remote Worker"
        })),
        agent_id: Some("agy".to_string()),
        branch_id: None,
        subagent_id: None,
        detached: false,
        detached_at_epoch: None,
        turn_meta: None,
    };

    let cat = projector.project_entry(sid, &portal_entry, 0);
    match cat {
        CatalogEntry::ToolCall {
            tool_name, portal, ..
        } => {
            assert_eq!(tool_name.as_deref(), Some("polyglot_send_to_session"));
            let p = portal.expect("projected portal metadata");
            assert_eq!(p.target_session_id.as_deref(), Some("sess-target-99"));
            assert_eq!(p.target_node_id.as_deref(), Some("node-remote-2"));
            assert_eq!(p.target_title.as_deref(), Some("Remote Worker"));
        }
        other => panic!("expected tool_call, got {other:?}"),
    }

    // Also verify large oldText (> 256 KiB) + small newText (10 KiB) never bundles a partial oldText
    // tail into a `section: "new"` item (Spear R2 regression) and reassembles losslessly.
    let old_text = "旧代码行_αβγ\n".repeat(18_000); // ~306 KiB
    let new_text = "新代码行_🚀✨\n".repeat(500); // ~10.5 KiB
    let diff_entry = TranscriptEntry::ToolCall {
        id: "tc-diff-1".to_string(),
        timestamp: "2026-12-30T10:00:05Z".to_string(),
        tool_call_id: "call-diff-1".to_string(),
        title: "Edit src/lib.rs".to_string(),
        kind: Some("edit".to_string()),
        status: ToolCallStatus::Completed,
        content: vec![ToolCallContent::Diff {
            path: "src/lib.rs".to_string(),
            old_text: Some(old_text.clone()),
            new_text: new_text.clone(),
        }],
        locations: Vec::new(),
        raw_input: None,
        raw_output: None,
        agent_id: Some("agy".to_string()),
        branch_id: None,
        subagent_id: None,
        detached: false,
        detached_at_epoch: None,
        turn_meta: None,
    };

    let target = DetailTarget::Entry {
        entry_id: "tc-diff-1".to_string(),
        trace_entry_id: None,
    };
    let mut rebuilt_old = String::new();
    let mut rebuilt_new = String::new();
    let mut cursor: Option<DetailPageCursor> = None;
    let mut pages = 0usize;
    loop {
        pages += 1;
        assert!(pages <= 16);
        let shell = make_shell(
            "session.entry.detail.result",
            &format!("diff-pg-{pages}"),
            Some(&format!("diff-req-{pages}")),
        );
        let res = projector
            .build_entry_detail_page(
                sid,
                &target,
                DetailSourceRef::Entry {
                    entry: &diff_entry,
                    entry_id: "tc-diff-1",
                    trace_entry_id: None,
                },
                None,
                cursor.as_ref(),
                None,
                &shell,
            )
            .expect("diff detail page");
        validate_envelope_strict(&schema, &shell.wrap(&res));
        for item in &res.items {
            if let DetailPageItem::Diff {
                old_text: o,
                new_text: n,
                slice,
                ..
            } = item
            {
                if slice.section == acpd_core::hub::DiffTextSection::Old {
                    assert!(n.is_empty(), "section=old slice must not bundle newText");
                    if let Some(o_chunk) = o {
                        rebuilt_old.push_str(o_chunk);
                    }
                } else {
                    assert!(
                        o.is_none(),
                        "multi-page section=new slice must not bundle partial oldText tail"
                    );
                    rebuilt_new.push_str(n);
                }
            }
        }
        if !res.has_more {
            break;
        }
        cursor = res.next_cursor;
    }

    assert!(pages >= 3);
    assert_eq!(rebuilt_old, old_text);
    assert_eq!(rebuilt_new, new_text);
}

#[test]
fn oversized_delta_compaction_summary_and_entry_update_stay_within_256kib() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-synth-delta");
    let sid = "sess-synth-delta";
    let huge_summary = "阶段压缩摘要内容✨\n".repeat(14_000); // ~350 KiB
    let huge_reply = "助手长文更新段落🚀\n".repeat(14_000); // ~350 KiB

    let comp_entry = TranscriptEntry::Compaction {
        id: "comp-1".to_string(),
        timestamp: "2026-12-30T10:00:00Z".to_string(),
        trigger: acpd_core::acp::CompactionTrigger::Auto,
        status: acpd_core::acp::CompactionStatus::Completed,
        summary: Some(huge_summary.clone()),
        error: None,
        tokens_before: Some(120_000),
        tokens_after: Some(20_000),
        branch_id: None,
        detached: false,
        detached_at_epoch: None,
    };
    let assistant_entry = TranscriptEntry::AssistantMessage {
        id: "asst-1".to_string(),
        timestamp: "2026-12-30T10:00:01Z".to_string(),
        text: huge_reply.clone(),
        is_streaming: false,
        message_id: None,
        agent_id: Some("agy".to_string()),
        model_id: None,
        model_label: None,
        turn_usage: None,
        turn_duration_ms: Some(120),
        branch_id: None,
        subagent_id: None,
        detached: false,
        detached_at_epoch: None,
        summary_of_branch_id: None,
        landed_by: None,
        merge_group_id: None,
        landed_trace: Vec::new(),
        turn_meta: None,
    };

    let delta = acpd_core::hub::SessionDelta {
        session_id: sid.to_string(),
        seq: 7,
        coalesce_window_ms: 0,
        ops: vec![
            acpd_core::hub::TranscriptDeltaOp::EntryAppend {
                entry: comp_entry.clone(),
            },
            acpd_core::hub::TranscriptDeltaOp::EntryUpdate {
                entry_id: "asst-1".to_string(),
                entry: assistant_entry.clone(),
            },
        ],
    };

    let sizing_shell = make_shell("session.delta", "delta-1-p9999", None);
    let batches = projector.project_catalog_delta(&delta, &sizing_shell, |eid| match eid {
        "comp-1" => Some((comp_entry.clone(), 0)),
        "asst-1" => Some((assistant_entry.clone(), 1)),
        _ => None,
    });
    assert!(batches.len() >= 3);
    let mut rebuilt_reply = String::new();
    for (idx, b) in batches.iter().enumerate() {
        let final_id = if idx == 0 {
            "delta-1".to_string()
        } else {
            format!("delta-1-p{idx}")
        };
        let env = make_shell("session.delta", &final_id, None).wrap(b);
        validate_envelope_strict(&schema, &env);
        for op in &b.ops {
            match op {
                acpd_core::hub::CatalogDeltaOp::EntryUpdate {
                    entry: CatalogEntry::AssistantMessage { text, .. },
                    ..
                } => rebuilt_reply.push_str(text),
                acpd_core::hub::CatalogDeltaOp::TextAppend {
                    entry_id, delta, ..
                } if entry_id == "asst-1" => rebuilt_reply.push_str(delta),
                _ => {}
            }
        }
    }
    assert_eq!(rebuilt_reply, huge_reply);
}
