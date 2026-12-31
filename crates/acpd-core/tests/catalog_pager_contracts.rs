//! Pure black-box behavioral characterization contracts (T1-T7) for `catalog_pager`
//! covering snapshot degradation/aggregation, windowed pagination and cursor error matrices,
//! entry detail projection/filtering/cursor-reset boundaries, paginated approvals, asset
//! resolution & exact image deduplication, full delta/portal projection, and cache eviction.

use std::collections::{BTreeMap, HashMap};

use acpd_core::acp::{
    AvailableCommand, CompactionStatus, CompactionTrigger, ConfigOption, ContentBlock,
    EmbeddedResource, GoalSnapshot, GoalStatus, PermissionOption, PlanEntry, StopReason,
    TokenUsage, ToolCallContent, ToolCallStatus,
};
use acpd_core::catalog_pager::{
    dedup_raw_output_exact_images, resolve_entry_asset, CatalogProjectionState, DetailSourceRef,
    EnvelopeShell, DEFAULT_CATALOG_PAGE_MAX_ENTRIES, HARD_CATALOG_PAGE_MAX_ENTRIES,
};
use acpd_core::hub::{
    AgentActivityState, ApprovalKind, ApprovalRequestedEvent, BackgroundTaskKind,
    BackgroundTaskRecord, BackgroundTaskStatus, BranchHandleRecord, BranchHandleStatus,
    CatalogDeltaOp, CatalogEntry, CatalogErrorCode, CatalogPageCursor, ChildCompletionStatus,
    DetailKind, DetailPageCursor, DetailPageItem, DetailTarget, DetailTextEncoding,
    DiffTextSection, PendingPermissionPayload, PendingQuestionMode, ProviderAffinityRecord,
    QueuedPromptRecord, SessionDelta, SessionPortalAction, SessionPortalOutcome,
    SessionSnapshotEvent, SessionStatus, SessionUsage, SideBranchRecord, SideBranchStatus,
    SideBranchSummaryIndex, SteerPhase, ToolOutputOrigin, TranscriptDeltaOp, TranscriptEntry,
    MAX_WIRE_PAGE_BYTES, SNAPSHOT_MIN_ENTRIES_BUDGET_BYTES,
};
use acpd_core::reducer::SessionState;
use acpd_core::transfer::{base64_encode, sha256_bytes_hex};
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
        node_id: Some("node-example-1".to_string()),
        correlation_id: corr.map(ToOwned::to_owned),
    }
}

fn make_snapshot(session_id: &str, entries: Vec<TranscriptEntry>) -> SessionSnapshotEvent {
    let mut state = SessionState::new(
        session_id.to_string(),
        Some("node-example-1".to_string()),
        None,
        "/workspace/demo-app".to_string(),
        "agy".to_string(),
        "Example Session".to_string(),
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

fn make_user_prompt(id: &str, text: &str) -> TranscriptEntry {
    TranscriptEntry::UserPrompt {
        id: id.to_string(),
        timestamp: "2026-12-30T10:00:00Z".to_string(),
        text: text.to_string(),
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
    }
}

fn make_assistant(id: &str, text: &str, is_streaming: bool) -> TranscriptEntry {
    TranscriptEntry::AssistantMessage {
        id: id.to_string(),
        timestamp: "2026-12-30T10:00:01Z".to_string(),
        text: text.to_string(),
        is_streaming,
        message_id: None,
        agent_id: Some("agy".to_string()),
        model_id: None,
        model_label: None,
        turn_usage: None,
        turn_duration_ms: None,
        branch_id: None,
        subagent_id: None,
        detached: false,
        detached_at_epoch: None,
        summary_of_branch_id: None,
        landed_by: None,
        merge_group_id: None,
        landed_trace: Vec::new(),
        turn_meta: None,
    }
}

fn make_tool_call(
    id: &str,
    title: &str,
    status: ToolCallStatus,
    content: Vec<ToolCallContent>,
    raw_input: Option<Value>,
    raw_output: Option<Value>,
) -> TranscriptEntry {
    TranscriptEntry::ToolCall {
        id: id.to_string(),
        timestamp: "2026-12-30T10:00:02Z".to_string(),
        tool_call_id: format!("call-{id}"),
        title: title.to_string(),
        kind: Some("execute".to_string()),
        status,
        content,
        locations: Vec::new(),
        raw_input,
        raw_output,
        agent_id: Some("agy".to_string()),
        branch_id: None,
        subagent_id: None,
        detached: false,
        detached_at_epoch: None,
        turn_meta: None,
    }
}

fn make_queued_prompt(
    id: &str,
    text: &str,
    created_at_ms: Option<u64>,
    created_at: Option<&str>,
) -> QueuedPromptRecord {
    QueuedPromptRecord {
        id: id.to_string(),
        text: text.to_string(),
        blocks: Vec::new(),
        attachments: Vec::new(),
        workflow_mode_name: None,
        sender_device_name: None,
        source_session_id: None,
        source_session_title: None,
        delegation_depth: None,
        delegation_chain: Vec::new(),
        config_overrides: BTreeMap::new(),
        restore_config_after_turn: BTreeMap::new(),
        created_at_ms,
        created_at: created_at.map(ToOwned::to_owned),
        is_child_completion_notification: false,
        turn_meta: None,
    }
}

// ============================================================================
// T1: Snapshot degradation, touched_files aggregation, and timestamp fallbacks
// ============================================================================

#[test]
fn t1_snapshot_empty_low_budget_degradation_and_metadata_overflow() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-t1-snap");
    let sid = "sess-t1-snap";

    // 1. Empty session snapshot.
    let empty_snap = make_snapshot(sid, Vec::new());
    let empty_shell = make_shell("session.snapshot", "snap-empty", Some("sub-empty"));
    let empty_cat = projector
        .build_catalog_snapshot(&empty_snap, &empty_shell)
        .expect("empty snapshot");
    validate_envelope_strict(&schema, &empty_shell.wrap(&empty_cat));
    assert!(empty_cat.entries.is_empty());
    assert_eq!(empty_cat.total_entry_count, 0);
    assert!(!empty_cat.has_more_before);
    assert!(empty_cat.next_before_cursor.is_none());

    // 2. Metadata leaving < 16 KiB budget gracefully degrades to empty entries + cursor.
    let entries = vec![
        make_user_prompt("u-0", "first message"),
        make_assistant("a-1", "second message", false),
    ];
    let mut tight_snap = make_snapshot(sid, entries.clone());
    // Fill `plan` so the metadata-only outer envelope lands inside
    // (MAX_WIRE_PAGE_BYTES - SNAPSHOT_MIN_ENTRIES_BUDGET_BYTES, MAX_WIRE_PAGE_BYTES].
    let target_meta_bytes = MAX_WIRE_PAGE_BYTES - SNAPSHOT_MIN_ENTRIES_BUDGET_BYTES + 4 * 1024;
    let filler_chunk = "p".repeat(1024);
    let chunk_count = target_meta_bytes / 1060;
    tight_snap.plan = (0..chunk_count)
        .map(|i| PlanEntry {
            content: format!("step-{i:04}-{filler_chunk}"),
            status: "pending".to_string(),
            priority: None,
        })
        .collect();

    let tight_shell = make_shell("session.snapshot", "snap-tight", Some("sub-tight"));
    let tight_cat = projector
        .build_catalog_snapshot(&tight_snap, &tight_shell)
        .expect("tight metadata snapshot should degrade gracefully");
    let tight_env = tight_shell.wrap(&tight_cat);
    let tight_len = serde_json::to_vec(&tight_env).unwrap().len();
    assert!(
        MAX_WIRE_PAGE_BYTES - tight_len < SNAPSHOT_MIN_ENTRIES_BUDGET_BYTES,
        "test setup must leave < 16 KiB headroom, got {} remaining bytes",
        MAX_WIRE_PAGE_BYTES - tight_len
    );
    validate_envelope_strict(&schema, &tight_env);
    assert!(tight_cat.entries.is_empty());
    assert_eq!(tight_cat.total_entry_count, 2);
    assert!(tight_cat.has_more_before);
    assert_eq!(
        tight_cat.next_before_cursor,
        Some(CatalogPageCursor {
            entry_seq: 2,
            text_end_byte: None,
        })
    );

    // Following the degraded cursor via `build_catalog_entries_page` recovers all entries.
    let page_shell = make_shell("session.entries.page.result", "pg-after-deg", Some("r1"));
    let page = projector
        .build_catalog_entries_page(
            sid,
            &entries,
            tight_cat.next_before_cursor.as_ref(),
            None,
            &page_shell,
        )
        .expect("follow degraded snapshot cursor");
    validate_envelope_strict(&schema, &page_shell.wrap(&page));
    assert_eq!(page.entries.len(), 2);
    assert!(!page.has_more_before);
    assert!(page.next_before_cursor.is_none());

    // 3. Metadata baseline exceeding 256 KiB returns PayloadTooLarge.
    let mut overflow_snap = make_snapshot(sid, entries);
    overflow_snap.plan = vec![PlanEntry {
        content: "x".repeat(MAX_WIRE_PAGE_BYTES + 2048),
        status: "pending".to_string(),
        priority: None,
    }];
    let overflow_shell = make_shell("session.snapshot", "snap-overflow", Some("sub-ovf"));
    let err = projector
        .build_catalog_snapshot(&overflow_snap, &overflow_shell)
        .expect_err("metadata baseline > 256 KiB must fail");
    assert_eq!(err, CatalogErrorCode::PayloadTooLarge);
}

#[test]
fn t1_snapshot_touched_files_aggregation_and_queued_prompt_timestamp_fallbacks() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-t1-agg");
    let sid = "sess-t1-agg";

    let entries = vec![
        // File A: modify (+1, -0, is_deleted=false)
        make_tool_call(
            "tc-1",
            "Modify A",
            ToolCallStatus::Completed,
            vec![ToolCallContent::Diff {
                path: "src/a.rs".to_string(),
                old_text: Some("l1\nl2\n".to_string()),
                new_text: "l1\nl2\nl3\n".to_string(),
            }],
            None,
            None,
        ),
        // File A: delete (+0, -3, is_deleted=true) -> modify-then-delete terminal state is deleted
        make_tool_call(
            "tc-2",
            "Delete A",
            ToolCallStatus::Completed,
            vec![ToolCallContent::Diff {
                path: "src/a.rs".to_string(),
                old_text: Some("l1\nl2\nl3\n".to_string()),
                new_text: String::new(),
            }],
            None,
            None,
        ),
        // File B: delete (+0, -2, is_deleted=true)
        make_tool_call(
            "tc-3",
            "Delete B",
            ToolCallStatus::Completed,
            vec![ToolCallContent::Diff {
                path: "src/b.rs".to_string(),
                old_text: Some("old1\nold2\n".to_string()),
                new_text: String::new(),
            }],
            None,
            None,
        ),
        // File B: recreate (+3, -0, is_deleted=false) -> delete-then-create terminal state is alive
        make_tool_call(
            "tc-4",
            "Recreate B",
            ToolCallStatus::Completed,
            vec![ToolCallContent::Diff {
                path: "src/b.rs".to_string(),
                old_text: None,
                new_text: "new1\nnew2\nnew3\n".to_string(),
            }],
            None,
            None,
        ),
    ];

    let mut snap = make_snapshot(sid, entries);
    let rfc_q = "2026-12-30T10:15:30.250Z";
    let expected_q_ms = chrono::DateTime::parse_from_rfc3339(rfc_q)
        .unwrap()
        .timestamp_millis() as u64;
    let rfc_s = "2026-12-30T11:20:00Z";
    let expected_s_ms = chrono::DateTime::parse_from_rfc3339(rfc_s)
        .unwrap()
        .timestamp_millis() as u64;

    snap.queued_prompts = vec![
        make_queued_prompt(
            "q-explicit",
            "explicit ms",
            Some(1_700_000_000_123),
            Some(rfc_q),
        ),
        make_queued_prompt("q-rfc-fallback", "rfc fallback", None, Some(rfc_q)),
        make_queued_prompt("q-invalid-ts", "invalid ts", None, Some("not-a-timestamp")),
        make_queued_prompt("q-missing-ts", "missing ts", None, None),
    ];
    snap.steer_phase = SteerPhase::AwaitingToolBoundary;
    snap.steer_buffer = vec![
        make_queued_prompt("s-rfc-fallback", "steer valid", None, Some(rfc_s)),
        make_queued_prompt(
            "s-pre-epoch",
            "steer pre-epoch",
            None,
            Some("1960-01-01T00:00:00Z"),
        ),
        make_queued_prompt("s-invalid", "steer bad", None, Some("bad-date")),
    ];

    let shell = make_shell("session.snapshot", "snap-agg", Some("sub-agg"));
    let cat = projector
        .build_catalog_snapshot(&snap, &shell)
        .expect("build snapshot");
    validate_envelope_strict(&schema, &shell.wrap(&cat));

    // Verify touched_files accumulation & terminal `is_deleted` overwrite in deterministic sorted order.
    assert_eq!(cat.touched_files.len(), 2);
    assert_eq!(cat.touched_files[0].path, "src/a.rs");
    assert_eq!(cat.touched_files[0].added_lines, 1);
    assert_eq!(cat.touched_files[0].removed_lines, 3);
    assert!(cat.touched_files[0].is_deleted);

    assert_eq!(cat.touched_files[1].path, "src/b.rs");
    assert_eq!(cat.touched_files[1].added_lines, 3);
    assert_eq!(cat.touched_files[1].removed_lines, 2);
    assert!(!cat.touched_files[1].is_deleted);

    // Verify queued_prompts & steer_buffer timestamp fallback and degradation to 0.
    assert_eq!(cat.queued_prompts[0].created_at_ms, 1_700_000_000_123);
    assert_eq!(cat.queued_prompts[1].created_at_ms, expected_q_ms);
    assert_eq!(cat.queued_prompts[2].created_at_ms, 0);
    assert_eq!(cat.queued_prompts[3].created_at_ms, 0);

    assert_eq!(cat.steer_buffer[0].created_at_ms, expected_s_ms);
    assert_eq!(cat.steer_buffer[1].created_at_ms, 0);
    assert_eq!(cat.steer_buffer[2].created_at_ms, 0);
}

// ============================================================================
// T2: Windowed catalog pagination, clamping, cursor errors, and prose slicing
// ============================================================================

#[test]
fn t2_window_base_seq_local_zero_wrap_entry_zero_and_max_entries_clamping() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-t2-win");
    let sid = "sess-t2-win";

    // 1. Non-zero window_base_seq (global total=15, window covers seq 10..15).
    let window: Vec<TranscriptEntry> = (10..15u64)
        .map(|s| make_user_prompt(&format!("u-{s}"), &format!("msg {s}")))
        .collect();

    let shell1 = make_shell("session.entries.page.result", "w1", Some("rw1"));
    let p1 = projector
        .build_catalog_entries_page_from_window(sid, 15, 10, &window, None, Some(3), &shell1)
        .expect("window page 1");
    validate_envelope_strict(&schema, &shell1.wrap(&p1));
    let seqs1: Vec<u64> = p1.entries.iter().map(CatalogEntry::seq).collect();
    assert_eq!(seqs1, vec![12, 13, 14]);
    assert!(p1.has_more_before);
    assert_eq!(
        p1.next_before_cursor,
        Some(CatalogPageCursor {
            entry_seq: 12,
            text_end_byte: None,
        })
    );

    let shell2 = make_shell("session.entries.page.result", "w2", Some("rw2"));
    let p2 = projector
        .build_catalog_entries_page_from_window(
            sid,
            15,
            10,
            &window,
            p1.next_before_cursor.as_ref(),
            Some(10),
            &shell2,
        )
        .expect("window page 2");
    validate_envelope_strict(&schema, &shell2.wrap(&p2));
    let seqs2: Vec<u64> = p2.entries.iter().map(CatalogEntry::seq).collect();
    assert_eq!(seqs2, vec![10, 11]);
    assert!(p2.has_more_before);
    assert_eq!(
        p2.next_before_cursor,
        Some(CatalogPageCursor {
            entry_seq: 10,
            text_end_byte: None,
        })
    );

    // 2. local_idx == 0 wrap-back: cursor at window_base_seq (10) returns empty entries
    // while preserving has_more_before = true and cursor pointing at window_base_seq.
    let shell_wrap = make_shell("session.entries.page.result", "w-wrap", Some("r-wrap"));
    let p_wrap = projector
        .build_catalog_entries_page_from_window(
            sid,
            15,
            10,
            &window,
            Some(&CatalogPageCursor {
                entry_seq: 10,
                text_end_byte: None,
            }),
            Some(5),
            &shell_wrap,
        )
        .expect("local_idx == 0 wrap");
    validate_envelope_strict(&schema, &shell_wrap.wrap(&p_wrap));
    assert!(p_wrap.entries.is_empty());
    assert!(p_wrap.has_more_before);
    assert_eq!(
        p_wrap.next_before_cursor,
        Some(CatalogPageCursor {
            entry_seq: 10,
            text_end_byte: None,
        })
    );

    // 3. entry_seq == 0 yields empty terminal page.
    let shell_zero = make_shell("session.entries.page.result", "w-zero", Some("r-zero"));
    let p_zero = projector
        .build_catalog_entries_page_from_window(
            sid,
            15,
            10,
            &window,
            Some(&CatalogPageCursor {
                entry_seq: 0,
                text_end_byte: None,
            }),
            Some(10),
            &shell_zero,
        )
        .expect("entry_seq == 0 empty page");
    validate_envelope_strict(&schema, &shell_zero.wrap(&p_zero));
    assert!(p_zero.entries.is_empty());
    assert!(!p_zero.has_more_before);
    assert!(p_zero.next_before_cursor.is_none());

    // 4. max_entries clamping to [1, 200] (plus default 80).
    let many: Vec<TranscriptEntry> = (0..210u64)
        .map(|s| make_user_prompt(&format!("m-{s}"), "hi"))
        .collect();

    let s_min = make_shell("session.entries.page.result", "clamp-min", Some("c-min"));
    let p_min = projector
        .build_catalog_entries_page_from_window(sid, 210, 0, &many, None, Some(0), &s_min)
        .expect("clamp min");
    validate_envelope_strict(&schema, &s_min.wrap(&p_min));
    assert_eq!(p_min.entries.len(), 1);
    assert_eq!(p_min.entries[0].seq(), 209);
    assert!(p_min.has_more_before);

    let s_max = make_shell("session.entries.page.result", "clamp-max", Some("c-max"));
    let p_max = projector
        .build_catalog_entries_page_from_window(sid, 210, 0, &many, None, Some(500), &s_max)
        .expect("clamp max");
    validate_envelope_strict(&schema, &s_max.wrap(&p_max));
    assert_eq!(p_max.entries.len(), HARD_CATALOG_PAGE_MAX_ENTRIES as usize);
    assert_eq!(p_max.entries.first().unwrap().seq(), 10);
    assert_eq!(p_max.entries.last().unwrap().seq(), 209);
    assert!(p_max.has_more_before);
    assert_eq!(
        p_max.next_before_cursor,
        Some(CatalogPageCursor {
            entry_seq: 10,
            text_end_byte: None,
        })
    );

    let s_def = make_shell("session.entries.page.result", "clamp-def", Some("c-def"));
    let p_def = projector
        .build_catalog_entries_page_from_window(sid, 210, 0, &many, None, None, &s_def)
        .expect("default limit");
    validate_envelope_strict(&schema, &s_def.wrap(&p_def));
    assert_eq!(
        p_def.entries.len(),
        DEFAULT_CATALOG_PAGE_MAX_ENTRIES as usize
    );
}

#[test]
fn t2_invalid_cursor_matrix_and_unsliceable_payload_too_large() {
    let mut projector = CatalogProjectionState::with_boot_id("boot-t2-err");
    let sid = "sess-t2-err";

    // Window covers global seq 5..8:
    // seq 5: UserPrompt with multibyte UTF-8 ("中文🚀")
    // seq 6: ToolCall (non-prose)
    // seq 7: Compaction with summary: None
    let window = vec![
        make_user_prompt("u-5", "中文🚀"),
        make_tool_call(
            "tc-6",
            "Run check",
            ToolCallStatus::Completed,
            vec![],
            None,
            None,
        ),
        TranscriptEntry::Compaction {
            id: "cmp-7".to_string(),
            timestamp: "2026-12-30T10:00:03Z".to_string(),
            status: CompactionStatus::Completed,
            trigger: CompactionTrigger::Auto,
            summary: None,
            tokens_before: None,
            tokens_after: None,
            error: None,
            branch_id: None,
            detached: false,
            detached_at_epoch: None,
        },
    ];
    let shell = make_shell("session.entries.page.result", "err-pg", Some("r-err"));

    let invalid_cursors = [
        // entry_seq > total_entry_count (with text_end_byte = None)
        CatalogPageCursor {
            entry_seq: 9,
            text_end_byte: None,
        },
        // entry_seq < window_base_seq (with text_end_byte = Some)
        CatalogPageCursor {
            entry_seq: 4,
            text_end_byte: Some(1),
        },
        // entry_seq >= window_base_seq + window.len()
        CatalogPageCursor {
            entry_seq: 8,
            text_end_byte: Some(1),
        },
        // text_end_byte == 0
        CatalogPageCursor {
            entry_seq: 5,
            text_end_byte: Some(0),
        },
        // text_end_byte > prose.len() ("中文🚀" is 10 UTF-8 bytes)
        CatalogPageCursor {
            entry_seq: 5,
            text_end_byte: Some(11),
        },
        // text_end_byte inside 3-byte CJK scalar (byte 1)
        CatalogPageCursor {
            entry_seq: 5,
            text_end_byte: Some(1),
        },
        // text_end_byte inside 4-byte emoji scalar (byte 7)
        CatalogPageCursor {
            entry_seq: 5,
            text_end_byte: Some(7),
        },
        // Non-prose ToolCall given text_end_byte
        CatalogPageCursor {
            entry_seq: 6,
            text_end_byte: Some(1),
        },
        // Compaction with summary: None given text_end_byte
        CatalogPageCursor {
            entry_seq: 7,
            text_end_byte: Some(1),
        },
    ];

    for cursor in &invalid_cursors {
        let err = projector
            .build_catalog_entries_page_from_window(sid, 8, 5, &window, Some(cursor), None, &shell)
            .expect_err("cursor must be rejected");
        assert_eq!(
            err,
            CatalogErrorCode::InvalidCursor,
            "expected InvalidCursor for {cursor:?}"
        );
    }

    // Unsliceable oversized entry (> 256 KiB ToolCall title) returns PayloadTooLarge.
    let huge_tool = vec![make_tool_call(
        "tc-huge",
        &"T".repeat(MAX_WIRE_PAGE_BYTES + 1024),
        ToolCallStatus::Completed,
        Vec::new(),
        None,
        None,
    )];
    let ovf_err = projector
        .build_catalog_entries_page_from_window(sid, 1, 0, &huge_tool, None, None, &shell)
        .expect_err("oversized unsliceable entry must fail");
    assert_eq!(ovf_err, CatalogErrorCode::PayloadTooLarge);
}

#[test]
fn t2_compaction_and_child_completion_oversized_reverse_pagination_lossless() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-t2-prose");
    let sid = "sess-t2-prose";

    let comp_summary = "压缩摘要多字节内容🚀✨\n".repeat(12_000); // ~420 KiB
    let child_summary = "子任务汇总段落🌟🔧\n".repeat(12_000); // ~360 KiB

    let entries = vec![
        TranscriptEntry::Compaction {
            id: "cmp-0".to_string(),
            timestamp: "2026-12-30T10:00:00Z".to_string(),
            status: CompactionStatus::Completed,
            trigger: CompactionTrigger::Manual,
            summary: Some(comp_summary.clone()),
            tokens_before: Some(150_000),
            tokens_after: Some(25_000),
            error: None,
            branch_id: None,
            detached: false,
            detached_at_epoch: None,
        },
        TranscriptEntry::ChildCompletion {
            id: "child-1".to_string(),
            timestamp: "2026-12-30T10:00:05Z".to_string(),
            child_session_id: "sess-child-1".to_string(),
            child_title: Some("Background Audit".to_string()),
            source_node_id: "node-example-1".to_string(),
            status: ChildCompletionStatus::Completed,
            summary: Some(child_summary.clone()),
            error: None,
            branch_id: None,
            detached: false,
            detached_at_epoch: None,
        },
    ];

    let mut slices: BTreeMap<u64, Vec<(u64, String, u64)>> = BTreeMap::new();
    let mut cursor: Option<CatalogPageCursor> = None;
    let mut pages = 0usize;

    loop {
        pages += 1;
        assert!(pages <= 16, "reverse pagination must terminate");
        let shell = make_shell(
            "session.entries.page.result",
            &format!("prose-pg-{pages}"),
            Some(&format!("prose-req-{pages}")),
        );
        let page = projector
            .build_catalog_entries_page_from_window(
                sid,
                entries.len() as u64,
                0,
                &entries,
                cursor.as_ref(),
                Some(20),
                &shell,
            )
            .expect("paginated prose page");
        validate_envelope_strict(&schema, &shell.wrap(&page));
        for e in &page.entries {
            match e {
                CatalogEntry::Compaction {
                    seq,
                    summary: Some(s),
                    summary_slice: Some(sl),
                    ..
                }
                | CatalogEntry::ChildCompletion {
                    seq,
                    summary: Some(s),
                    summary_slice: Some(sl),
                    ..
                } => {
                    assert_eq!(s.len() as u64, sl.length_bytes);
                    slices.entry(*seq).or_default().push((
                        sl.offset_bytes,
                        s.clone(),
                        sl.total_bytes,
                    ));
                }
                other => panic!("unexpected entry: {other:?}"),
            }
        }
        if !page.has_more_before {
            assert!(page.next_before_cursor.is_none());
            break;
        }
        cursor = page.next_before_cursor;
        assert!(cursor.is_some());
    }

    assert!(pages >= 4, "two >350 KiB summaries must span >= 4 pages");
    for (seq, expected) in [(0u64, comp_summary), (1u64, child_summary)] {
        let mut parts = slices.remove(&seq).expect("slices collected");
        parts.sort_by_key(|(off, _, _)| *off);
        let mut offset = 0u64;
        let mut rebuilt = String::new();
        for (off, chunk, total) in parts {
            assert_eq!(off, offset, "no gap or overlap on seq {seq}");
            assert_eq!(total, expected.len() as u64);
            rebuilt.push_str(&chunk);
            offset += chunk.len() as u64;
        }
        assert_eq!(rebuilt, expected);
    }
}

// ============================================================================
// T3: Entry detail projection, filtering, landed_trace, cursor edges & mutation
// ============================================================================

#[test]
fn t3_detail_five_part_order_kinds_filter_thought_shell_landed_trace_and_unavailable() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-t3-parts");
    let sid = "sess-t3-parts";

    let img_b64 = base64_encode(b"\x89PNG\r\n\x1a\nsynthetic");
    // Deliberately scramble content[] order to verify canonical 5-part ordering:
    // tool_input -> terminal -> diff -> tool_output -> image.
    let tool = make_tool_call(
        "tc-all",
        "All parts tool",
        ToolCallStatus::Completed,
        vec![
            ToolCallContent::Content {
                content: ContentBlock::Image {
                    data: img_b64.clone(),
                    mime_type: "image/png".to_string(),
                    uri: None,
                },
            },
            ToolCallContent::Content {
                content: ContentBlock::Text {
                    text: "content text block".to_string(),
                },
            },
            ToolCallContent::Content {
                content: ContentBlock::Resource {
                    resource: EmbeddedResource {
                        uri: "file:///workspace/demo-app/README.md".to_string(),
                        mime_type: Some("text/markdown".to_string()),
                        text: Some("embedded resource text".to_string()),
                        blob: None,
                    },
                },
            },
            ToolCallContent::Content {
                content: ContentBlock::ResourceLink {
                    uri: "https://example.com/spec".to_string(),
                    name: "Spec Link".to_string(),
                    title: None,
                    description: None,
                    mime_type: None,
                    size: None,
                },
            },
            ToolCallContent::Diff {
                path: "src/main.rs".to_string(),
                old_text: Some("fn old() {}\n".to_string()),
                new_text: "fn new() {}\n".to_string(),
            },
            ToolCallContent::Terminal {
                terminal_id: "term-1".to_string(),
                command: Some("cargo check".to_string()),
                output: Some("Finished dev profile\n".to_string()),
                exit_code: Some(0),
            },
        ],
        Some(json!({ "cmd": "cargo check" })),
        Some(json!({ "ok": true, "blob": img_b64 })),
    );

    let target = DetailTarget::Entry {
        entry_id: "tc-all".to_string(),
        trace_entry_id: None,
    };
    let shell = make_shell("session.entry.detail.result", "det-all", Some("r-all"));
    let res = projector
        .build_entry_detail_page(
            sid,
            &target,
            DetailSourceRef::Entry {
                entry: &tool,
                entry_id: "tc-all",
                trace_entry_id: None,
            },
            None,
            None,
            None,
            &shell,
        )
        .expect("5-part detail page");
    validate_envelope_strict(&schema, &shell.wrap(&res));

    // Expected exact order: ToolInput, Terminal, Diff, 3x ContentText ToolOutput, 1x RawOutput ToolOutput, Image.
    assert_eq!(res.items.len(), 8);
    assert!(matches!(
        res.items[0],
        DetailPageItem::ToolInput { part_index: 0, .. }
    ));
    assert!(matches!(
        res.items[1],
        DetailPageItem::Terminal { part_index: 1, .. }
    ));
    assert!(matches!(
        res.items[2],
        DetailPageItem::Diff { part_index: 2, .. }
    ));
    assert!(matches!(
        res.items[3],
        DetailPageItem::ToolOutput {
            part_index: 3,
            origin: ToolOutputOrigin::ContentText,
            ..
        }
    ));
    assert!(matches!(
        res.items[4],
        DetailPageItem::ToolOutput {
            part_index: 4,
            origin: ToolOutputOrigin::ContentText,
            ..
        }
    ));
    assert!(matches!(
        res.items[5],
        DetailPageItem::ToolOutput {
            part_index: 5,
            origin: ToolOutputOrigin::ContentText,
            ..
        }
    ));
    assert!(matches!(
        res.items[6],
        DetailPageItem::ToolOutput {
            part_index: 6,
            origin: ToolOutputOrigin::RawOutput,
            ..
        }
    ));
    assert!(matches!(
        res.items[7],
        DetailPageItem::Image { part_index: 7, .. }
    ));

    // kinds_filter keeps only Diff and Image; non-matching filter yields DetailNotAvailable.
    let f_shell = make_shell("session.entry.detail.result", "det-filt", Some("r-filt"));
    let filtered = projector
        .build_entry_detail_page(
            sid,
            &target,
            DetailSourceRef::Entry {
                entry: &tool,
                entry_id: "tc-all",
                trace_entry_id: None,
            },
            Some(&[DetailKind::Diff, DetailKind::Image]),
            None,
            None,
            &f_shell,
        )
        .expect("filtered detail page");
    validate_envelope_strict(&schema, &f_shell.wrap(&filtered));
    assert_eq!(filtered.items.len(), 2);
    assert!(matches!(
        filtered.items[0],
        DetailPageItem::Diff { part_index: 0, .. }
    ));
    assert!(matches!(
        filtered.items[1],
        DetailPageItem::Image { part_index: 1, .. }
    ));

    let empty_filter_err = projector
        .build_entry_detail_page(
            sid,
            &target,
            DetailSourceRef::Entry {
                entry: &tool,
                entry_id: "tc-all",
                trace_entry_id: None,
            },
            Some(&[DetailKind::Thought]),
            None,
            None,
            &f_shell,
        )
        .expect_err("non-matching kinds filter");
    assert_eq!(empty_filter_err, CatalogErrorCode::DetailNotAvailable);

    // Thought detail & empty Thought -> DetailNotAvailable.
    let thought = TranscriptEntry::Thought {
        id: "th-1".to_string(),
        timestamp: "2026-12-30T10:00:00Z".to_string(),
        text: "analyzing invariants".to_string(),
        started_at: "2026-12-30T10:00:00Z".to_string(),
        completed_at: Some("2026-12-30T10:00:02Z".to_string()),
        agent_id: Some("agy".to_string()),
        model_id: None,
        model_label: None,
        branch_id: None,
        subagent_id: None,
        detached: false,
        detached_at_epoch: None,
        turn_meta: None,
    };
    let th_target = DetailTarget::Entry {
        entry_id: "th-1".to_string(),
        trace_entry_id: None,
    };
    let th_shell = make_shell("session.entry.detail.result", "det-th", Some("r-th"));
    let th_res = projector
        .build_entry_detail_page(
            sid,
            &th_target,
            DetailSourceRef::Entry {
                entry: &thought,
                entry_id: "th-1",
                trace_entry_id: None,
            },
            None,
            None,
            None,
            &th_shell,
        )
        .expect("thought detail");
    validate_envelope_strict(&schema, &th_shell.wrap(&th_res));
    assert!(matches!(
        &th_res.items[0],
        DetailPageItem::Thought { text, .. } if text == "analyzing invariants"
    ));

    // LocalShell stdout + stderr ordering.
    let local_shell = TranscriptEntry::LocalShell {
        id: "sh-1".to_string(),
        timestamp: "2026-12-30T10:00:00Z".to_string(),
        command: "cargo test".to_string(),
        working_directory: "/workspace/demo-app".to_string(),
        stdout: "ok\n".to_string(),
        stderr: "warn\n".to_string(),
        exit_code: Some(0),
        is_running: false,
        shared_with_agent: false,
        context_delivered: false,
        duration_ms: Some(120),
        branch_id: None,
        detached: false,
        detached_at_epoch: None,
    };
    let sh_target = DetailTarget::Entry {
        entry_id: "sh-1".to_string(),
        trace_entry_id: None,
    };
    let sh_shell = make_shell("session.entry.detail.result", "det-sh", Some("r-sh"));
    let sh_res = projector
        .build_entry_detail_page(
            sid,
            &sh_target,
            DetailSourceRef::Entry {
                entry: &local_shell,
                entry_id: "sh-1",
                trace_entry_id: None,
            },
            None,
            None,
            None,
            &sh_shell,
        )
        .expect("local shell detail");
    validate_envelope_strict(&schema, &sh_shell.wrap(&sh_res));
    assert_eq!(sh_res.items.len(), 2);
    assert!(matches!(
        &sh_res.items[0],
        DetailPageItem::ShellStdout { part_index: 0, data, .. } if data == "ok\n"
    ));
    assert!(matches!(
        &sh_res.items[1],
        DetailPageItem::ShellStderr { part_index: 1, data, .. } if data == "warn\n"
    ));

    // landed_trace detail: trace_entry_id propagates into EntryAssetSource and forces settled hash tag.
    let trace_tool = make_tool_call(
        "trace-tc-1",
        "Landed trace tool",
        ToolCallStatus::InProgress, // even if raw status was InProgress, landedTrace is frozen/settled
        vec![ToolCallContent::Content {
            content: ContentBlock::Image {
                data: img_b64,
                mime_type: "image/png".to_string(),
                uri: None,
            },
        }],
        None,
        None,
    );
    let trace_target = DetailTarget::Entry {
        entry_id: "asst-parent".to_string(),
        trace_entry_id: Some("trace-tc-1".to_string()),
    };
    let tr_shell = make_shell("session.entry.detail.result", "det-tr", Some("r-tr"));
    let tr_res = projector
        .build_entry_detail_page(
            sid,
            &trace_target,
            DetailSourceRef::Entry {
                entry: &trace_tool,
                entry_id: "asst-parent",
                trace_entry_id: Some("trace-tc-1"),
            },
            None,
            None,
            None,
            &tr_shell,
        )
        .expect("landed_trace detail");
    validate_envelope_strict(&schema, &tr_shell.wrap(&tr_res));
    assert!(tr_res.detail_tag.starts_with("sha256:"));
    match &tr_res.items[0] {
        DetailPageItem::Image { source, .. } => {
            assert_eq!(source.entry_id, "asst-parent");
            assert_eq!(source.trace_entry_id.as_deref(), Some("trace-tc-1"));
            assert_eq!(source.asset_id, "img-0");
        }
        other => panic!("expected Image item, got {other:?}"),
    }

    // DetailNotAvailable for entries without detail parts.
    let prompt = make_user_prompt("u-no-det", "plain text");
    let no_det_target = DetailTarget::Entry {
        entry_id: "u-no-det".to_string(),
        trace_entry_id: None,
    };
    assert_eq!(
        projector.build_entry_detail_page(
            sid,
            &no_det_target,
            DetailSourceRef::Entry {
                entry: &prompt,
                entry_id: "u-no-det",
                trace_entry_id: None,
            },
            None,
            None,
            None,
            &sh_shell,
        ),
        Err(CatalogErrorCode::DetailNotAvailable)
    );
}

#[test]
fn t3_detail_cursor_boundaries_part_skip_ignore_etag_diffs_and_image_overflow() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-t3-cur");
    let sid = "sess-t3-cur";

    // 1. cur_offset == part_len skips cleanly to part 1; cursor.is_some() ignores if_none_match_tag.
    let mut shell_entry = TranscriptEntry::LocalShell {
        id: "sh-cur".to_string(),
        timestamp: "2026-12-30T10:00:00Z".to_string(),
        command: "run".to_string(),
        working_directory: "/workspace/demo-app".to_string(),
        stdout: "abc中文".to_string(), // 9 bytes
        stderr: "err-tail".to_string(),
        exit_code: None,
        is_running: true,
        shared_with_agent: false,
        context_delivered: false,
        duration_ms: None,
        branch_id: None,
        detached: false,
        detached_at_epoch: None,
    };
    let target = DetailTarget::Entry {
        entry_id: "sh-cur".to_string(),
        trace_entry_id: None,
    };

    let s1 = make_shell("session.entry.detail.result", "cur-1", Some("rc1"));
    let r1 = projector
        .build_entry_detail_page(
            sid,
            &target,
            DetailSourceRef::Entry {
                entry: &shell_entry,
                entry_id: "sh-cur",
                trace_entry_id: None,
            },
            None,
            None,
            None,
            &s1,
        )
        .expect("page 1");
    validate_envelope_strict(&schema, &s1.wrap(&r1));
    let gen0 = match &r1.items[0] {
        DetailPageItem::ShellStdout {
            part_generation, ..
        } => part_generation.clone(),
        other => panic!("expected ShellStdout, got {other:?}"),
    };

    // cur_offset == part_len (9) skips part 0 and yields part 1 (ShellStderr);
    // passing matching if_none_match_tag alongside cursor.is_some() must NOT short-circuit to notModified.
    let s_skip = make_shell("session.entry.detail.result", "cur-skip", Some("rc-skip"));
    let r_skip = projector
        .build_entry_detail_page(
            sid,
            &target,
            DetailSourceRef::Entry {
                entry: &shell_entry,
                entry_id: "sh-cur",
                trace_entry_id: None,
            },
            None,
            Some(&DetailPageCursor {
                part_index: 0,
                part_generation: gen0.clone(),
                byte_offset: 9,
            }),
            Some(&r1.detail_tag),
            &s_skip,
        )
        .expect("cur_offset == part_len skip");
    validate_envelope_strict(&schema, &s_skip.wrap(&r_skip));
    assert!(!r_skip.not_modified);
    assert!(!r_skip.reset_to_start);
    assert_eq!(r_skip.items.len(), 1);
    assert!(matches!(
        &r_skip.items[0],
        DetailPageItem::ShellStderr { part_index: 1, data, .. } if data == "err-tail"
    ));

    // Invalid UTF-8 mid-scalar offset (byte 4 inside '中') & out-of-bounds offset (10) return InvalidCursor.
    for bad_off in [4u64, 10u64] {
        let err = projector
            .build_entry_detail_page(
                sid,
                &target,
                DetailSourceRef::Entry {
                    entry: &shell_entry,
                    entry_id: "sh-cur",
                    trace_entry_id: None,
                },
                None,
                Some(&DetailPageCursor {
                    part_index: 0,
                    part_generation: gen0.clone(),
                    byte_offset: bad_off,
                }),
                None,
                &s_skip,
            )
            .expect_err("invalid detail cursor offset");
        assert_eq!(err, CatalogErrorCode::InvalidCursor);
    }

    // Case 3a: out-of-range part_index resets to start (0, 0).
    let s_oob = make_shell("session.entry.detail.result", "cur-oob", Some("rc-oob"));
    let r_oob = projector
        .build_entry_detail_page(
            sid,
            &target,
            DetailSourceRef::Entry {
                entry: &shell_entry,
                entry_id: "sh-cur",
                trace_entry_id: None,
            },
            None,
            Some(&DetailPageCursor {
                part_index: 99,
                part_generation: gen0.clone(),
                byte_offset: 0,
            }),
            None,
            &s_oob,
        )
        .expect("oob part_index resets");
    validate_envelope_strict(&schema, &s_oob.wrap(&r_oob));
    assert!(r_oob.reset_to_start);
    assert!(matches!(
        r_oob.items[0],
        DetailPageItem::ShellStdout { part_index: 0, .. }
    ));

    // Case 2: non-prefix replacement of stdout rotates part_generation and sets replaced = true.
    if let TranscriptEntry::LocalShell { stdout, .. } = &mut shell_entry {
        *stdout = "COMPLETELY_NEW".to_string();
    }
    let s_rep = make_shell("session.entry.detail.result", "cur-rep", Some("rc-rep"));
    let r_rep = projector
        .build_entry_detail_page(
            sid,
            &target,
            DetailSourceRef::Entry {
                entry: &shell_entry,
                entry_id: "sh-cur",
                trace_entry_id: None,
            },
            None,
            Some(&DetailPageCursor {
                part_index: 0,
                part_generation: gen0,
                byte_offset: 3,
            }),
            None,
            &s_rep,
        )
        .expect("case 2 replacement");
    validate_envelope_strict(&schema, &s_rep.wrap(&r_rep));
    assert!(!r_rep.reset_to_start);
    assert!(matches!(
        &r_rep.items[0],
        DetailPageItem::ShellStdout {
            part_index: 0,
            replaced: true,
            data,
            ..
        } if data == "COMPLETELY_NEW"
    ));

    // 2. Single-page small Diff.
    let small_diff_entry = make_tool_call(
        "tc-small-diff",
        "Small diff",
        ToolCallStatus::Completed,
        vec![ToolCallContent::Diff {
            path: "src/lib.rs".to_string(),
            old_text: Some("let x = 1;\n".to_string()),
            new_text: "let x = 2;\n".to_string(),
        }],
        None,
        None,
    );
    let sd_target = DetailTarget::Entry {
        entry_id: "tc-small-diff".to_string(),
        trace_entry_id: None,
    };
    let sd_shell = make_shell("session.entry.detail.result", "sd-1", Some("rsd"));
    let sd_res = projector
        .build_entry_detail_page(
            sid,
            &sd_target,
            DetailSourceRef::Entry {
                entry: &small_diff_entry,
                entry_id: "tc-small-diff",
                trace_entry_id: None,
            },
            None,
            None,
            None,
            &sd_shell,
        )
        .expect("small diff");
    validate_envelope_strict(&schema, &sd_shell.wrap(&sd_res));
    assert!(!sd_res.has_more);
    match &sd_res.items[0] {
        DetailPageItem::Diff {
            is_deleted,
            old_text,
            new_text,
            slice,
            ..
        } => {
            assert!(!is_deleted);
            assert_eq!(old_text.as_deref(), Some("let x = 1;\n"));
            assert_eq!(new_text, "let x = 2;\n");
            assert_eq!(slice.section, DiffTextSection::New);
            assert!(slice.is_complete);
        }
        other => panic!("expected Diff, got {other:?}"),
    }

    // 3. Pure-delete large Diff (> 350 KiB old_text, empty new_text) paginates under section=old losslessly.
    let deleted_old = "删除旧内容行🔥\n".repeat(19_000); // ~399 KiB
    let del_diff_entry = make_tool_call(
        "tc-del-diff",
        "Delete large file",
        ToolCallStatus::Completed,
        vec![ToolCallContent::Diff {
            path: "src/obsolete.rs".to_string(),
            old_text: Some(deleted_old.clone()),
            new_text: String::new(),
        }],
        None,
        None,
    );
    let dd_target = DetailTarget::Entry {
        entry_id: "tc-del-diff".to_string(),
        trace_entry_id: None,
    };
    let mut rebuilt_deleted = String::new();
    let mut del_cursor: Option<DetailPageCursor> = None;
    let mut del_pages = 0usize;
    loop {
        del_pages += 1;
        assert!(del_pages <= 16);
        let d_shell = make_shell(
            "session.entry.detail.result",
            &format!("dd-{del_pages}"),
            Some(&format!("rdd-{del_pages}")),
        );
        let d_res = projector
            .build_entry_detail_page(
                sid,
                &dd_target,
                DetailSourceRef::Entry {
                    entry: &del_diff_entry,
                    entry_id: "tc-del-diff",
                    trace_entry_id: None,
                },
                None,
                del_cursor.as_ref(),
                None,
                &d_shell,
            )
            .expect("pure-delete diff page");
        validate_envelope_strict(&schema, &d_shell.wrap(&d_res));
        match &d_res.items[0] {
            DetailPageItem::Diff {
                is_deleted,
                old_text,
                new_text,
                slice,
                ..
            } => {
                assert!(*is_deleted);
                assert!(new_text.is_empty());
                assert_eq!(slice.section, DiffTextSection::Old);
                assert_eq!(slice.total_new_bytes, 0);
                assert_eq!(slice.is_complete, !d_res.has_more);
                rebuilt_deleted.push_str(old_text.as_deref().expect("old_text chunk"));
            }
            other => panic!("expected Diff item, got {other:?}"),
        }
        if !d_res.has_more {
            break;
        }
        del_cursor = d_res.next_cursor;
    }
    assert!(del_pages >= 2);
    assert_eq!(rebuilt_deleted, deleted_old);

    // 4. Single unsliceable Image item whose envelope exceeds 256 KiB returns PayloadTooLarge.
    let huge_mime_img = make_tool_call(
        "tc-img-ovf",
        "Oversized image metadata",
        ToolCallStatus::Completed,
        vec![ToolCallContent::Content {
            content: ContentBlock::Image {
                data: base64_encode(b"tiny"),
                mime_type: format!("image/png;param={}", "a".repeat(MAX_WIRE_PAGE_BYTES)),
                uri: None,
            },
        }],
        None,
        None,
    );
    let img_target = DetailTarget::Entry {
        entry_id: "tc-img-ovf".to_string(),
        trace_entry_id: None,
    };
    let img_shell = make_shell("session.entry.detail.result", "img-ovf", Some("r-img-ovf"));
    let img_err = projector
        .build_entry_detail_page(
            sid,
            &img_target,
            DetailSourceRef::Entry {
                entry: &huge_mime_img,
                entry_id: "tc-img-ovf",
                trace_entry_id: None,
            },
            None,
            None,
            None,
            &img_shell,
        )
        .expect_err("oversized unsliceable image item must fail");
    assert_eq!(img_err, CatalogErrorCode::PayloadTooLarge);
}

#[test]
fn t3_running_to_completed_transition_with_part_kind_change_sets_reset_to_start() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-t3-trans");
    let sid = "sess-t3-trans";
    let eid = "tc-transition-1";
    let target = DetailTarget::Entry {
        entry_id: eid.to_string(),
        trace_entry_id: None,
    };

    // Step 1: While running, part 0 is ToolOutput.
    let mut entry = make_tool_call(
        eid,
        "Streaming command",
        ToolCallStatus::InProgress,
        Vec::new(),
        None,
        Some(json!("streaming stdout line 1\n")),
    );
    let shell1 = make_shell("session.entry.detail.result", "tr-1", Some("r-tr-1"));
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
        .expect("running page 1");
    validate_envelope_strict(&schema, &shell1.wrap(&res1));
    let running_part_gen = match &res1.items[0] {
        DetailPageItem::ToolOutput {
            part_index: 0,
            part_generation,
            ..
        } => {
            assert!(part_generation.starts_with("live:"));
            part_generation.clone()
        }
        other => panic!("expected running ToolOutput at part 0, got {other:?}"),
    };

    // Step 2: Entry settles to Completed AND part 0 changes kind from ToolOutput -> ToolInput.
    // Because `resolve_tags` clears `tracked[key]` on `is_running == false`, the projector MUST
    // snapshot `prev_gen_kinds` BEFORE calling `resolve_tags` so it detects `kind_changed == true`
    // and emits `reset_to_start == true` rather than mistaking the new ToolInput for a Case-2 replacement.
    if let TranscriptEntry::ToolCall {
        status,
        raw_input,
        raw_output,
        ..
    } = &mut entry
    {
        *status = ToolCallStatus::Completed;
        *raw_input = Some(json!({ "command": "cargo check" }));
        *raw_output = Some(json!("streaming stdout line 1\ndone\n"));
    }

    let shell2 = make_shell("session.entry.detail.result", "tr-2", Some("r-tr-2"));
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
                part_generation: running_part_gen,
                byte_offset: 10,
            }),
            None,
            &shell2,
        )
        .expect("completed transition page");
    validate_envelope_strict(&schema, &shell2.wrap(&res2));
    assert!(
        res2.reset_to_start,
        "running->completed transition where partIndex 0 kind changes must set reset_to_start = true"
    );
    assert!(res2.detail_tag.starts_with("sha256:"));
    assert!(matches!(
        &res2.items[0],
        DetailPageItem::ToolInput {
            part_index: 0,
            replaced: false,
            ..
        }
    ));
}

// ============================================================================
// T4: Paginated approval requested — all kinds, fallback, degradation & whitelist
// ============================================================================

#[test]
fn t4_paginated_approval_all_kinds_fallback_degradation_and_question_whitelist() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-t4-appr");
    let sid = "sess-t4-appr";
    let shell = make_shell("approval.requested", "appr-t4", None);

    // 1. CrossSessionDispatch is rejected with InvalidPayload.
    let cross_ev = ApprovalRequestedEvent {
        approval_id: "appr-cross".to_string(),
        node_id: Some("node-example-1".to_string()),
        session_id: sid.to_string(),
        branch_id: None,
        kind: ApprovalKind::CrossSessionDispatch,
        received_at: "2026-12-30T10:00:00Z".to_string(),
        expires_at: None,
        permission: None,
        question: None,
    };
    assert_eq!(
        projector.build_paginated_approval_requested(&cross_ev, &shell),
        Err(CatalogErrorCode::InvalidPayload)
    );

    // 2. Permission with missing `permission` payload returns InvalidPayload.
    let missing_perm = ApprovalRequestedEvent {
        approval_id: "appr-perm-none".to_string(),
        node_id: Some("node-example-1".to_string()),
        session_id: sid.to_string(),
        branch_id: None,
        kind: ApprovalKind::Permission,
        received_at: "2026-12-30T10:00:00Z".to_string(),
        expires_at: None,
        permission: None,
        question: None,
    };
    assert_eq!(
        projector.build_paginated_approval_requested(&missing_perm, &shell),
        Err(CatalogErrorCode::InvalidPayload)
    );

    // 3. Permission without rawInput/rawOutput/content falls back to encoding whole `tool_call`.
    let fallback_perm = ApprovalRequestedEvent {
        approval_id: "appr-perm-fb".to_string(),
        node_id: Some("node-example-1".to_string()),
        session_id: sid.to_string(),
        branch_id: None,
        kind: ApprovalKind::Permission,
        received_at: "2026-12-30T10:00:00Z".to_string(),
        expires_at: None,
        permission: Some(PendingPermissionPayload {
            tool_call_id: Some("call-fb".to_string()),
            tool_name: Some("custom_tool".to_string()),
            title: Some("Custom tool".to_string()),
            kind: Some("other".to_string()),
            command_preview: None,
            tool_call: json!({ "toolCallId": "call-fb", "customArg": "value-1" }),
            options: vec![PermissionOption {
                option_id: "allow".to_string(),
                name: "Allow".to_string(),
                kind: "allow_once".to_string(),
            }],
        }),
        question: None,
    };
    let fb_res = projector
        .build_paginated_approval_requested(&fallback_perm, &shell)
        .expect("fallback whole tool_call");
    validate_envelope_strict(&schema, &shell.wrap(&fb_res));
    let fb_p = fb_res.permission.expect("permission");
    assert!(!fb_p.has_more_detail);
    assert_eq!(fb_p.inline_detail.len(), 1);
    match &fb_p.inline_detail[0] {
        DetailPageItem::ToolInput { encoding, data, .. } => {
            assert_eq!(*encoding, DetailTextEncoding::Json);
            let parsed: Value = serde_json::from_str(data).unwrap();
            assert_eq!(parsed["customArg"], "value-1");
        }
        other => panic!("expected fallback ToolInput, got {other:?}"),
    }

    // 4. fail_on_empty_overflow = false graceful degradation:
    // Size command_preview so the metadata + nextDetailCursor fits <= 256 KiB,
    // leaving < 120 bytes (< minimum serialized DetailPageItem), so inline_detail
    // degrades cleanly to [] with has_more_detail = true & cursor at (0, 0).
    let probe_perm = ApprovalRequestedEvent {
        approval_id: "appr-perm-deg".to_string(),
        node_id: Some("node-example-1".to_string()),
        session_id: sid.to_string(),
        branch_id: None,
        kind: ApprovalKind::Permission,
        received_at: "2026-12-30T10:00:00Z".to_string(),
        expires_at: None,
        permission: Some(PendingPermissionPayload {
            tool_call_id: Some("call-deg".to_string()),
            tool_name: Some("run_command".to_string()),
            title: Some("Tight budget".to_string()),
            kind: Some("execute".to_string()),
            command_preview: Some(String::new()),
            tool_call: json!({}),
            options: vec![PermissionOption {
                option_id: "allow".to_string(),
                name: "Allow".to_string(),
                kind: "allow_once".to_string(),
            }],
        }),
        question: None,
    };
    let probe_paginated = projector
        .build_paginated_approval_requested(&probe_perm, &shell)
        .expect("probe empty permission");
    validate_envelope_strict(&schema, &shell.wrap(&probe_paginated));
    let base_empty_len = shell.encoded_len(&probe_paginated);
    // Reserve ~200 bytes for `details` entry + `nextDetailCursor`, leaving < 100 bytes
    // which is strictly less than a single serialized DetailPageItem (~190+ bytes).
    let tight_preview_len = MAX_WIRE_PAGE_BYTES - base_empty_len - 200;
    let degraded_perm = ApprovalRequestedEvent {
        approval_id: "appr-perm-deg".to_string(),
        node_id: Some("node-example-1".to_string()),
        session_id: sid.to_string(),
        branch_id: None,
        kind: ApprovalKind::Permission,
        received_at: "2026-12-30T10:00:00Z".to_string(),
        expires_at: None,
        permission: Some(PendingPermissionPayload {
            tool_call_id: Some("call-deg".to_string()),
            tool_name: Some("run_command".to_string()),
            title: Some("Tight budget".to_string()),
            kind: Some("execute".to_string()),
            command_preview: Some("c".repeat(tight_preview_len)),
            tool_call: json!({ "rawInput": { "cmd": "echo hello" } }),
            options: vec![PermissionOption {
                option_id: "allow".to_string(),
                name: "Allow".to_string(),
                kind: "allow_once".to_string(),
            }],
        }),
        question: None,
    };
    let deg_res = projector
        .build_paginated_approval_requested(&degraded_perm, &shell)
        .expect("graceful empty inline_detail degradation");
    validate_envelope_strict(&schema, &shell.wrap(&deg_res));
    let deg_p = deg_res.permission.expect("permission");
    assert!(deg_p.inline_detail.is_empty());
    assert!(deg_p.has_more_detail);
    let deg_cur = deg_p.next_detail_cursor.expect("cursor at (0, 0)");
    assert_eq!(deg_cur.part_index, 0);
    assert_eq!(deg_cur.byte_offset, 0);

    // Following the degraded cursor via `build_entry_detail_page` recovers the full tool_input.
    let deg_det_shell = make_shell("session.entry.detail.result", "appr-deg-det", Some("r-deg"));
    let deg_det = projector
        .build_entry_detail_page(
            sid,
            &DetailTarget::Approval {
                approval_id: degraded_perm.approval_id.clone(),
            },
            DetailSourceRef::Approval(&degraded_perm),
            None,
            Some(&deg_cur),
            None,
            &deg_det_shell,
        )
        .expect("follow degraded approval cursor");
    validate_envelope_strict(&schema, &deg_det_shell.wrap(&deg_det));
    assert_eq!(deg_det.items.len(), 1);
    assert!(matches!(
        &deg_det.items[0],
        DetailPageItem::ToolInput { data, .. } if data.contains("echo hello")
    ));

    // 5. Permission metadata alone exceeding 256 KiB returns PayloadTooLarge.
    let overflow_perm = ApprovalRequestedEvent {
        approval_id: "appr-perm-ovf".to_string(),
        node_id: Some("node-example-1".to_string()),
        session_id: sid.to_string(),
        branch_id: None,
        kind: ApprovalKind::Permission,
        received_at: "2026-12-30T10:00:00Z".to_string(),
        expires_at: None,
        permission: Some(PendingPermissionPayload {
            tool_call_id: Some("call-ovf".to_string()),
            tool_name: Some("run_command".to_string()),
            title: Some("Overflow".to_string()),
            kind: Some("execute".to_string()),
            command_preview: Some("x".repeat(MAX_WIRE_PAGE_BYTES + 1024)),
            tool_call: json!({ "rawInput": "small" }),
            options: Vec::new(),
        }),
        question: None,
    };
    assert_eq!(
        projector.build_paginated_approval_requested(&overflow_perm, &shell),
        Err(CatalogErrorCode::PayloadTooLarge)
    );

    // 6. Question 6-key whitelist (requestedSchema, url, message, mode, elicitationId, toolCallId)
    // and invalid payload rejections.
    let make_q_event = |id: &str, q: Option<Value>| ApprovalRequestedEvent {
        approval_id: id.to_string(),
        node_id: Some("node-example-1".to_string()),
        session_id: sid.to_string(),
        branch_id: None,
        kind: ApprovalKind::Question,
        received_at: "2026-12-30T10:00:00Z".to_string(),
        expires_at: None,
        permission: None,
        question: q,
    };

    // Invalid: non-object, missing all 6 whitelisted keys, or wrong field type.
    for bad_q in [
        json!("raw-string"),
        json!([1, 2, 3]),
        json!({ "unexpectedKey": "value" }),
        json!({ "message": 12345 }),
    ] {
        assert_eq!(
            projector
                .build_paginated_approval_requested(&make_q_event("q-bad", Some(bad_q)), &shell),
            Err(CatalogErrorCode::InvalidPayload)
        );
    }

    // Valid: each of the 6 whitelisted keys individually accepted and schema-valid.
    let valid_cases = [
        (
            "q-schema",
            json!({
                "requestedSchema": {
                    "type": "object",
                    "properties": {
                        "target": { "type": "string", "title": "Target", "enum": ["dev", "prod"] }
                    },
                    "required": ["target"]
                }
            }),
            PendingQuestionMode::ElicitationForm,
            "q-schema",
        ),
        (
            "q-url",
            json!({ "url": "https://example.com/auth", "mode": "url" }),
            PendingQuestionMode::ElicitationUrl,
            "q-url",
        ),
        (
            "q-message",
            json!({ "message": "Please confirm deployment" }),
            PendingQuestionMode::ElicitationForm,
            "q-message",
        ),
        (
            "q-mode",
            json!({ "mode": "follow_up_prompt" }),
            PendingQuestionMode::FollowUpPrompt,
            "q-mode",
        ),
        (
            "q-elicit-id",
            json!({ "elicitationId": "elicit-42" }),
            PendingQuestionMode::ElicitationForm,
            "elicit-42",
        ),
        (
            "q-tool-call-id",
            json!({ "toolCallId": "call-q-99" }),
            PendingQuestionMode::ElicitationForm,
            "call-q-99",
        ),
    ];

    for (appr_id, payload, expected_mode, expected_qid) in valid_cases {
        let ev = make_q_event(appr_id, Some(payload));
        let res = projector
            .build_paginated_approval_requested(&ev, &shell)
            .expect("whitelisted question key must succeed");
        validate_envelope_strict(&schema, &shell.wrap(&res));
        let q = res.question.expect("projected PendingQuestionPayload");
        assert_eq!(q.mode, expected_mode);
        assert_eq!(q.id, expected_qid);
    }

    // Oversized Question (> 256 KiB) fails with PayloadTooLarge.
    let q_huge = make_q_event(
        "q-huge",
        Some(json!({ "message": "m".repeat(MAX_WIRE_PAGE_BYTES + 1024) })),
    );
    assert_eq!(
        projector.build_paginated_approval_requested(&q_huge, &shell),
        Err(CatalogErrorCode::PayloadTooLarge)
    );
}

// ============================================================================
// T5-T6: Asset resolution, exact image dedup, 17+ delta ops & 7 portal tools
// ============================================================================

#[test]
fn t5_resolve_entry_asset_errors_mime_sanitization_and_exact_image_refs_dedup() {
    // 1. Non-ToolCall entry -> AssetNotFound.
    let prompt = make_user_prompt("u-1", "hi");
    assert_eq!(
        resolve_entry_asset(&prompt, "img-0"),
        Err(CatalogErrorCode::AssetNotFound)
    );

    // 2. ToolCall with valid image, CRLF/control MIME, invalid MIME, and corrupt base64.
    let bytes0 = b"hello-asset-0";
    let b64_0 = base64_encode(bytes0);
    let sha_0 = sha256_bytes_hex(bytes0);

    let bytes1 = b"hello-asset-1";
    let b64_1 = base64_encode(bytes1);
    let sha_1 = sha256_bytes_hex(bytes1);

    let entry = make_tool_call(
        "tc-assets",
        "Assets test",
        ToolCallStatus::Completed,
        vec![
            ToolCallContent::Content {
                content: ContentBlock::Image {
                    data: b64_0.clone(),
                    mime_type: "  image/webp  ".to_string(),
                    uri: None,
                },
            },
            ToolCallContent::Content {
                content: ContentBlock::Image {
                    data: b64_1.clone(),
                    mime_type: "image/png\r\nX-Evil: injected".to_string(),
                    uri: None,
                },
            },
            ToolCallContent::Content {
                content: ContentBlock::Image {
                    data: b64_1.clone(),
                    mime_type: "not-a-valid-mime".to_string(),
                    uri: None,
                },
            },
            ToolCallContent::Content {
                content: ContentBlock::Image {
                    data: "!!!not_valid_base64!!!".to_string(),
                    mime_type: "image/png".to_string(),
                    uri: None,
                },
            },
        ],
        None,
        None,
    );

    let a0 = resolve_entry_asset(&entry, "img-0").expect("img-0");
    assert_eq!(a0.asset_id, "img-0");
    assert_eq!(a0.mime_type, "image/webp");
    assert_eq!(a0.byte_size, bytes0.len() as u64);
    assert_eq!(a0.sha256, sha_0);

    // CRLF header injection sanitized to application/octet-stream.
    let a1 = resolve_entry_asset(&entry, "img-1").expect("img-1");
    assert_eq!(a1.mime_type, "application/octet-stream");
    assert_eq!(a1.sha256, sha_1);

    // Missing slash MIME sanitized to application/octet-stream.
    let a2 = resolve_entry_asset(&entry, "img-2").expect("img-2");
    assert_eq!(a2.mime_type, "application/octet-stream");

    // Corrupt base64 -> InvalidPayload.
    assert_eq!(
        resolve_entry_asset(&entry, "img-3"),
        Err(CatalogErrorCode::InvalidPayload)
    );

    // Non-existent index -> AssetNotFound.
    assert_eq!(
        resolve_entry_asset(&entry, "img-4"),
        Err(CatalogErrorCode::AssetNotFound)
    );

    // 3. exact_image_refs dedup: strictly exact byte equality (no heuristic sniffing).
    let mut exact_map: HashMap<&str, String> = HashMap::new();
    exact_map.insert(b64_0.as_str(), "img-0".to_string());
    exact_map.insert(b64_1.as_str(), "img-1".to_string());

    let raw = json!({
        "exact": b64_0,
        "nested": {
            "list": [b64_1, format!("{b64_0} "), format!("prefix-{b64_0}"), 42, true, null]
        }
    });
    let deduped = dedup_raw_output_exact_images(&raw, &exact_map);
    assert_eq!(deduped["exact"], json!({ "$polyglotAssetRef": "img-0" }));
    assert_eq!(
        deduped["nested"]["list"][0],
        json!({ "$polyglotAssetRef": "img-1" })
    );
    // Near-misses (trailing space / prefix) MUST remain untouched strings.
    assert_eq!(deduped["nested"]["list"][1], json!(format!("{b64_0} ")));
    assert_eq!(
        deduped["nested"]["list"][2],
        json!(format!("prefix-{b64_0}"))
    );
    assert_eq!(deduped["nested"]["list"][3], json!(42));
    assert_eq!(deduped["nested"]["list"][4], json!(true));
    assert!(deduped["nested"]["list"][5].is_null());
}

#[test]
fn t5_project_catalog_delta_all_ops_expansion_and_multi_frame_splitting() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-t5-delta");
    let sid = "sess-t5-delta";

    let live_thought = TranscriptEntry::Thought {
        id: "th-live".to_string(),
        timestamp: "2026-12-30T10:00:00Z".to_string(),
        text: "thinking step".to_string(),
        started_at: "2026-12-30T10:00:00Z".to_string(),
        completed_at: None,
        agent_id: Some("agy".to_string()),
        model_id: None,
        model_label: None,
        branch_id: None,
        subagent_id: None,
        detached: false,
        detached_at_epoch: None,
        turn_meta: None,
    };
    let live_shell = TranscriptEntry::LocalShell {
        id: "sh-live".to_string(),
        timestamp: "2026-12-30T10:00:01Z".to_string(),
        command: "ls".to_string(),
        working_directory: "/workspace/demo-app".to_string(),
        stdout: "Cargo.toml\n".to_string(),
        stderr: String::new(),
        exit_code: Some(0),
        is_running: false,
        shared_with_agent: false,
        context_delivered: false,
        duration_ms: Some(15),
        branch_id: None,
        detached: false,
        detached_at_epoch: None,
    };
    let live_tool = make_tool_call(
        "tc-live",
        "Run build",
        ToolCallStatus::InProgress,
        Vec::new(),
        Some(json!({ "cmd": "cargo build" })),
        None,
    );
    let live_asst = make_assistant("asst-live", "hello", true);
    let live_user = make_user_prompt("u-live", "prompt");

    // 1. AffinitiesReplace alone is stripped and yields zero frames.
    let mut aff_map = BTreeMap::new();
    aff_map.insert(
        "agy".to_string(),
        ProviderAffinityRecord {
            acp_session_id: "acp-1".to_string(),
            synced_entry_count: 1,
            branch_id: None,
            mainline_epoch: 0,
            synced_up_to_entry_id: None,
            invalidated: false,
        },
    );
    let aff_only = SessionDelta {
        session_id: sid.to_string(),
        seq: 1,
        coalesce_window_ms: 16,
        ops: vec![TranscriptDeltaOp::AffinitiesReplace {
            provider_affinities: aff_map.clone(),
            acp_session_id: Some("acp-1".to_string()),
        }],
    };
    let shell_sizing = make_shell("session.delta", "d-1-p999", None);
    assert!(projector
        .project_catalog_delta(&aff_only, &shell_sizing, |_| None)
        .is_empty());

    // 2. Cover all active TranscriptDeltaOp variants (including live lookup & fallback paths).
    let full_delta = SessionDelta {
        session_id: sid.to_string(),
        seq: 2,
        coalesce_window_ms: 16,
        ops: vec![
            TranscriptDeltaOp::EntryAppend {
                entry: live_user.clone(),
            },
            TranscriptDeltaOp::EntryUpdate {
                entry_id: "asst-live".to_string(),
                entry: live_asst.clone(),
            },
            TranscriptDeltaOp::TextAppend {
                entry_id: "asst-live".to_string(),
                field: "text".to_string(),
                delta: " world".to_string(),
                is_streaming: Some(true),
            },
            TranscriptDeltaOp::TextAppend {
                entry_id: "th-live".to_string(),
                field: "text".to_string(),
                delta: " more".to_string(),
                is_streaming: None,
            },
            TranscriptDeltaOp::TextAppend {
                entry_id: "sh-live".to_string(),
                field: "stdout".to_string(),
                delta: "out".to_string(),
                is_streaming: None,
            },
            TranscriptDeltaOp::EntryFinalize {
                entry_id: "th-live".to_string(),
                completed_at: Some("2026-12-30T10:00:03Z".to_string()),
                is_streaming: false,
                exit_code: None,
                duration_ms: Some(3000),
                turn_usage: None,
                turn_duration_ms: None,
            },
            TranscriptDeltaOp::EntryFinalize {
                entry_id: "sh-live".to_string(),
                completed_at: None,
                is_streaming: false,
                exit_code: Some(0),
                duration_ms: Some(15),
                turn_usage: None,
                turn_duration_ms: None,
            },
            TranscriptDeltaOp::EntryFinalize {
                entry_id: "asst-live".to_string(),
                completed_at: Some("2026-12-30T10:00:04Z".to_string()),
                is_streaming: false,
                exit_code: None,
                duration_ms: None,
                turn_usage: Some(TokenUsage {
                    input_tokens: Some(10),
                    output_tokens: Some(20),
                    ..TokenUsage::default()
                }),
                turn_duration_ms: Some(400),
            },
            TranscriptDeltaOp::ToolCallPatch {
                entry_id: "tc-live".to_string(),
                tool_call_id: "call-tc-live".to_string(),
                title: Some("Run build".to_string()),
                kind: Some("execute".to_string()),
                status: Some(ToolCallStatus::InProgress),
                locations: None,
                content: None,
                raw_input: None,
                raw_output: None,
                terminal_output_delta: None,
                terminal_meta_id: None,
                terminal_exit_code: None,
            },
            TranscriptDeltaOp::ToolCallPatch {
                entry_id: "tc-missing".to_string(),
                tool_call_id: "call-missing".to_string(),
                title: Some("Fallback".to_string()),
                kind: Some("read".to_string()),
                status: Some(ToolCallStatus::Pending),
                locations: None,
                content: None,
                raw_input: None,
                raw_output: None,
                terminal_output_delta: None,
                terminal_meta_id: None,
                terminal_exit_code: None,
            },
            TranscriptDeltaOp::PlanReplace {
                entries: vec![PlanEntry {
                    content: "step 1".to_string(),
                    status: "in_progress".to_string(),
                    priority: Some("high".to_string()),
                }],
            },
            TranscriptDeltaOp::GoalUpdate {
                goal: Some(GoalSnapshot {
                    status: GoalStatus::Active,
                    objective: Some("Ship tests".to_string()),
                    ..GoalSnapshot::default()
                }),
            },
            TranscriptDeltaOp::UsageUpdate {
                usage: SessionUsage::default(),
            },
            TranscriptDeltaOp::ConfigOptionsReplace {
                config_options: vec![ConfigOption {
                    id: "model".to_string(),
                    name: "Model".to_string(),
                    category: Some("model".to_string()),
                    description: None,
                    option_type: "select".to_string(),
                    current_value: "default".to_string(),
                    options: Vec::new(),
                }],
            },
            TranscriptDeltaOp::CommandsReplace {
                commands: vec![AvailableCommand {
                    name: "/help".to_string(),
                    description: "Show help".to_string(),
                    input_hint: None,
                    meta: None,
                }],
            },
            TranscriptDeltaOp::StatusUpdate {
                status: SessionStatus::Running,
                activity_state: AgentActivityState::Working,
                detail: Some("running".to_string()),
                last_stop_reason: Some(StopReason::EndTurn),
            },
            TranscriptDeltaOp::TitleUpdate {
                title: "Updated Title".to_string(),
            },
            TranscriptDeltaOp::QueueReplace {
                queued_prompts: vec![make_queued_prompt(
                    "q-1",
                    "next",
                    None,
                    Some("2026-12-30T10:00:00Z"),
                )],
                is_paused: true,
                pause_reason: Some("manual".to_string()),
            },
            TranscriptDeltaOp::SteerStateUpdate {
                phase: SteerPhase::Cancelling,
                buffered_prompts: vec![make_queued_prompt("s-1", "steer", Some(1234), None)],
            },
            TranscriptDeltaOp::BackgroundTasksReplace {
                tasks: vec![BackgroundTaskRecord {
                    id: "bg-1".to_string(),
                    tool_call_id: None,
                    title: "Watcher".to_string(),
                    kind: BackgroundTaskKind::Monitor,
                    status: BackgroundTaskStatus::Running,
                    started_at: Some("2026-12-30T10:00:00Z".to_string()),
                    detail: None,
                }],
            },
            TranscriptDeltaOp::MainlineReset {
                anchor_entry_id: "u-live".to_string(),
                previous_epoch: 0,
                mainline_epoch: 1,
                detached_entry_ids: vec!["asst-live".to_string()],
                detached_branch_ids: vec!["br-1".to_string()],
                unlanded_branch_ids: vec!["br-1".to_string()],
            },
            TranscriptDeltaOp::MainlineUndoReset {
                restored_epoch: 0,
                mainline_epoch: 2,
                restored_entry_ids: vec!["asst-live".to_string()],
                restored_branch_ids: vec!["br-1".to_string()],
            },
            TranscriptDeltaOp::SideBranchesReplace {
                side_branches: vec![SideBranchRecord {
                    branch_id: "br-1".to_string(),
                    anchor_entry_id: "u-live".to_string(),
                    agent_profile_id: "agy".to_string(),
                    status: SideBranchStatus::Active,
                    mainline_epoch: 0,
                    title: Some("Alt".to_string()),
                    worktree_path: None,
                    summary_entry_id: None,
                    merge_group_id: None,
                    detached_at_epoch: None,
                    pinned: false,
                    tags: Vec::new(),
                    return_policy: None,
                    landed_by: None,
                    turn_status: None,
                    suppressed_questions_count: 0,
                    has_unlanded_updates: false,
                    created_at: "2026-12-30T10:00:00Z".to_string(),
                    updated_at: None,
                }],
            },
            TranscriptDeltaOp::BranchHandlesReplace {
                branch_handles: vec![BranchHandleRecord {
                    branch_id: "br-1".to_string(),
                    agent_profile_id: "agy".to_string(),
                    mainline_epoch: 0,
                    acp_session_id: "acp-br-1".to_string(),
                    synced_entry_count: 1,
                    synced_up_to_entry_id: Some("u-live".to_string()),
                    status: BranchHandleStatus::Active,
                }],
            },
            TranscriptDeltaOp::AffinitiesReplace {
                provider_affinities: aff_map,
                acp_session_id: None,
            },
        ],
    };

    let batches = projector.project_catalog_delta(&full_delta, &shell_sizing, |eid| match eid {
        "u-live" => Some((live_user.clone(), 0)),
        "asst-live" => Some((live_asst.clone(), 1)),
        "th-live" => Some((live_thought.clone(), 2)),
        "sh-live" => Some((live_shell.clone(), 3)),
        "tc-live" => Some((live_tool.clone(), 4)),
        _ => None,
    });
    assert_eq!(batches.len(), 1);
    let env = make_shell("session.delta", "d-2", None).wrap(&batches[0]);
    validate_envelope_strict(&schema, &env);
    // 25 input ops minus 1 stripped AffinitiesReplace = 24 catalog ops.
    assert_eq!(batches[0].ops.len(), 24);
    assert!(matches!(
        batches[0].ops[3],
        CatalogDeltaOp::ThoughtPatch { .. }
    ));
    assert!(matches!(
        batches[0].ops[4],
        CatalogDeltaOp::LocalShellPatch { .. }
    ));
    assert!(matches!(
        batches[0].ops[16],
        CatalogDeltaOp::SessionMetaUpdate {
            title: Some(ref t),
            ..
        } if t == "Updated Title"
    ));

    // 3. Oversized TextAppend (> 360 KiB multibyte UTF-8) expands and splits across multiple <= 256 KiB frames.
    let huge_chunk = "流式增量文本🚀✨\n".repeat(15_000); // ~390 KiB
    let huge_delta = SessionDelta {
        session_id: sid.to_string(),
        seq: 3,
        coalesce_window_ms: 16,
        ops: vec![TranscriptDeltaOp::TextAppend {
            entry_id: "asst-live".to_string(),
            field: "text".to_string(),
            delta: huge_chunk.clone(),
            is_streaming: Some(true),
        }],
    };
    let split_batches = projector.project_catalog_delta(&huge_delta, &shell_sizing, |_| None);
    assert!(split_batches.len() >= 2);
    let mut rebuilt = String::new();
    for (idx, b) in split_batches.iter().enumerate() {
        let e = make_shell("session.delta", &format!("d-3-p{idx}"), None).wrap(b);
        validate_envelope_strict(&schema, &e);
        for op in &b.ops {
            if let CatalogDeltaOp::TextAppend { delta, .. } = op {
                rebuilt.push_str(delta);
            }
        }
    }
    assert_eq!(rebuilt, huge_chunk);

    // 4. Multi-op batch splitting when two ~150 KiB ops cannot fit in one 256 KiB frame.
    let med_a = make_user_prompt("u-med-a", &"A".repeat(150_000));
    let med_b = make_user_prompt("u-med-b", &"B".repeat(150_000));
    let med_delta = SessionDelta {
        session_id: sid.to_string(),
        seq: 4,
        coalesce_window_ms: 16,
        ops: vec![
            TranscriptDeltaOp::EntryAppend {
                entry: med_a.clone(),
            },
            TranscriptDeltaOp::EntryAppend {
                entry: med_b.clone(),
            },
        ],
    };
    let med_batches = projector.project_catalog_delta(&med_delta, &shell_sizing, |eid| match eid {
        "u-med-a" => Some((med_a.clone(), 5)),
        "u-med-b" => Some((med_b.clone(), 6)),
        _ => None,
    });
    assert_eq!(med_batches.len(), 2);
    for (idx, b) in med_batches.iter().enumerate() {
        validate_envelope_strict(
            &schema,
            &make_shell("session.delta", &format!("d-4-p{idx}"), None).wrap(b),
        );
    }

    // 5. project_single_running_patch & project_branch_peek_result smoke contracts.
    assert!(matches!(
        projector.project_single_running_patch(sid, &live_tool, 4),
        Some(CatalogDeltaOp::ToolCallPatch { .. })
    ));
    assert!(matches!(
        projector.project_single_running_patch(sid, &live_thought, 2),
        Some(CatalogDeltaOp::ThoughtPatch { .. })
    ));
    assert!(matches!(
        projector.project_single_running_patch(sid, &live_shell, 3),
        Some(CatalogDeltaOp::LocalShellPatch { .. })
    ));
    assert!(projector
        .project_single_running_patch(sid, &live_user, 0)
        .is_none());

    let peek = projector.project_branch_peek_result(
        sid,
        1,
        std::slice::from_ref(&live_user),
        vec![SideBranchSummaryIndex {
            branch_id: "br-1".to_string(),
            agent_profile_id: "agy".to_string(),
            status: SideBranchStatus::Active,
            anchor_entry_id: "u-live".to_string(),
            summary_entry_id: None,
            summary_preview: Some("preview".to_string()),
            turn_status: None,
            message_count: Some(1),
        }],
        Some(std::slice::from_ref(&live_asst)),
    );
    let peek_shell = make_shell("session.branch.peek.result", "peek-1", Some("r-peek"));
    validate_envelope_strict(&schema, &peek_shell.wrap(&peek));
}

#[test]
fn t6_project_session_portal_all_seven_first_party_tools_and_outcomes() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-t6-portal");
    let sid = "sess-t6-portal";

    let portal_entries = vec![
        // 1. polyglot_create_session (via call_mcp_tool ToolName + Arguments, output overrides input)
        make_tool_call(
            "p-1",
            "Create session",
            ToolCallStatus::Completed,
            Vec::new(),
            Some(json!({
                "ToolName": "polyglot_create_session",
                "Arguments": { "title": "Draft Title", "nodeId": "node-in" }
            })),
            Some(json!({
                "sessionId": "sess-new-1",
                "nodeId": "node-out",
                "nodeName": "Primary Node",
                "title": "Final Title"
            })),
        ),
        // 2. polyglot_send_to_session (dispatched)
        make_tool_call(
            "p-2",
            "Send",
            ToolCallStatus::Completed,
            Vec::new(),
            Some(json!({ "name": "polyglot_send_to_session", "sessionId": "sess-2" })),
            Some(json!({ "outcome": "dispatched" })),
        ),
        // 3. polyglot_read_session (queued)
        make_tool_call(
            "p-3",
            "polyglot_read_session",
            ToolCallStatus::Completed,
            Vec::new(),
            Some(json!({ "sessionId": "sess-3" })),
            Some(json!({ "status": "queued" })),
        ),
        // 4. polyglot_read_session_diffs (denied + diffCount)
        make_tool_call(
            "p-4",
            "polyglot_read_session_diffs",
            ToolCallStatus::Completed,
            Vec::new(),
            Some(json!({ "sessionId": "sess-4" })),
            Some(json!({ "status": "denied", "diffCount": 7 })),
        ),
        // 5. polyglot_branch_fanout (branches[])
        make_tool_call(
            "p-5",
            "polyglot_branch_fanout",
            ToolCallStatus::Completed,
            Vec::new(),
            None,
            Some(json!({
                "branches": [
                    { "branchId": "br-a", "agentProfileId": "agy", "title": "Alpha" },
                    { "branchId": "br-b", "agentProfileId": "codex" }
                ]
            })),
        ),
        // 6. polyglot_branch_peek (readBranchId fallback + InProgress -> Pending)
        make_tool_call(
            "p-6",
            "polyglot_branch_peek",
            ToolCallStatus::InProgress,
            Vec::new(),
            Some(json!({ "readBranchId": "br-peek-1" })),
            None,
        ),
        // 7. polyglot_branch_return (Failed status -> Failed outcome)
        make_tool_call(
            "p-7",
            "polyglot_branch_return",
            ToolCallStatus::Failed,
            Vec::new(),
            Some(json!({ "branchId": "br-ret-1" })),
            None,
        ),
        // 8. Completed with output status "error" -> Failed outcome
        make_tool_call(
            "p-8",
            "polyglot_send_to_session",
            ToolCallStatus::Completed,
            Vec::new(),
            Some(json!({ "sessionId": "sess-8" })),
            Some(json!({ "status": "error" })),
        ),
        // 9. Non-portal tool -> portal: None
        make_tool_call(
            "p-9",
            "polyglot_list_sessions",
            ToolCallStatus::Completed,
            Vec::new(),
            None,
            None,
        ),
    ];

    let snap = make_snapshot(sid, portal_entries);
    let shell = make_shell("session.snapshot", "snap-portal", Some("sub-portal"));
    let cat = projector
        .build_catalog_snapshot(&snap, &shell)
        .expect("portal snapshot");
    validate_envelope_strict(&schema, &shell.wrap(&cat));

    let portal_of = |idx: usize| match &cat.entries[idx] {
        CatalogEntry::ToolCall { portal, .. } => portal.as_ref(),
        other => panic!("expected ToolCall at {idx}, got {other:?}"),
    };

    let p1 = portal_of(0).expect("create_session portal");
    assert_eq!(p1.action, SessionPortalAction::CreateSession);
    assert_eq!(p1.outcome, SessionPortalOutcome::Ok);
    assert_eq!(p1.target_session_id.as_deref(), Some("sess-new-1"));
    assert_eq!(p1.target_node_id.as_deref(), Some("node-out"));
    assert_eq!(p1.target_node_name.as_deref(), Some("Primary Node"));
    assert_eq!(p1.target_title.as_deref(), Some("Final Title"));

    let p2 = portal_of(1).expect("send_to_session portal");
    assert_eq!(p2.action, SessionPortalAction::SendToSession);
    assert_eq!(p2.outcome, SessionPortalOutcome::Dispatched);
    assert_eq!(p2.target_session_id.as_deref(), Some("sess-2"));

    let p3 = portal_of(2).expect("read_session portal");
    assert_eq!(p3.action, SessionPortalAction::ReadSession);
    assert_eq!(p3.outcome, SessionPortalOutcome::Queued);

    let p4 = portal_of(3).expect("read_session_diffs portal");
    assert_eq!(p4.action, SessionPortalAction::ReadSessionDiffs);
    assert_eq!(p4.outcome, SessionPortalOutcome::Denied);
    assert_eq!(p4.diff_count, Some(7));

    let p5 = portal_of(4).expect("branch_fanout portal");
    assert_eq!(p5.action, SessionPortalAction::BranchFanout);
    assert_eq!(p5.outcome, SessionPortalOutcome::Ok);
    assert_eq!(p5.branches.len(), 2);
    assert_eq!(p5.branches[0].branch_id, "br-a");
    assert_eq!(p5.branches[0].agent_profile_id.as_deref(), Some("agy"));
    assert_eq!(p5.branches[0].title.as_deref(), Some("Alpha"));
    assert_eq!(p5.branches[1].branch_id, "br-b");

    let p6 = portal_of(5).expect("branch_peek portal");
    assert_eq!(p6.action, SessionPortalAction::BranchPeek);
    assert_eq!(p6.outcome, SessionPortalOutcome::Pending);
    assert_eq!(p6.branch_id.as_deref(), Some("br-peek-1"));

    let p7 = portal_of(6).expect("branch_return portal");
    assert_eq!(p7.action, SessionPortalAction::BranchReturn);
    assert_eq!(p7.outcome, SessionPortalOutcome::Failed);
    assert_eq!(p7.branch_id.as_deref(), Some("br-ret-1"));

    let p8 = portal_of(7).expect("error outcome portal");
    assert_eq!(p8.outcome, SessionPortalOutcome::Failed);

    assert!(portal_of(8).is_none());
}

// ============================================================================
// T7: evict_session isolation & 4,096 cap order-independent invariants
// ============================================================================

#[test]
fn t7_evict_session_isolates_target_and_4096_cap_preserves_order_independent_invariants() {
    let schema = load_schema();
    let mut projector = CatalogProjectionState::with_boot_id("boot-t7-evict");

    let running_a = make_tool_call(
        "tc-a",
        "Run A",
        ToolCallStatus::InProgress,
        Vec::new(),
        None,
        Some(json!("alpha output")),
    );
    let running_b = make_tool_call(
        "tc-b",
        "Run B",
        ToolCallStatus::InProgress,
        Vec::new(),
        None,
        Some(json!("beta output")),
    );
    let running_prefix_sibling = make_tool_call(
        "tc-a2",
        "Run A2",
        ToolCallStatus::InProgress,
        Vec::new(),
        None,
        Some(json!("alpha-2 output")),
    );

    let tag_of = |e: &CatalogEntry| match e {
        CatalogEntry::ToolCall { detail_tag, .. } => detail_tag.clone(),
        other => panic!("expected ToolCall, got {other:?}"),
    };

    let tag_a_before = tag_of(&projector.project_entry("sess-alpha", &running_a, 0));
    let tag_b_before = tag_of(&projector.project_entry("sess-beta", &running_b, 0));
    let tag_a2_before =
        tag_of(&projector.project_entry("sess-alpha-2", &running_prefix_sibling, 0));
    assert!(tag_a_before.starts_with("live:"));
    assert!(tag_b_before.starts_with("live:"));
    assert!(tag_a2_before.starts_with("live:"));

    // Evict only "sess-alpha": its tracked entry rotates on next projection, while
    // "sess-beta" and prefix-sharing "sess-alpha-2" remain completely untouched.
    projector.evict_session("sess-alpha");

    let tag_a_after = tag_of(&projector.project_entry("sess-alpha", &running_a, 0));
    let tag_b_after = tag_of(&projector.project_entry("sess-beta", &running_b, 0));
    let tag_a2_after = tag_of(&projector.project_entry("sess-alpha-2", &running_prefix_sibling, 0));

    assert_ne!(
        tag_a_after, tag_a_before,
        "evicted session's running entry must mint a fresh live detailTag"
    );
    assert_eq!(
        tag_b_after, tag_b_before,
        "unrelated session must not be evicted"
    );
    assert_eq!(
        tag_a2_after, tag_a2_before,
        "prefix-sharing session id must not be evicted"
    );

    // Cross the 4,096 MAX_TRACKED_ENTRIES ceiling cleanly.
    // Because internal eviction iterates a standard HashMap in non-deterministic order,
    // assert ONLY order-independent invariants (never which specific running entry was evicted).
    let settled_entry = make_tool_call(
        "tc-settled-ref",
        "Settled check",
        ToolCallStatus::Completed,
        Vec::new(),
        Some(json!({ "k": "v" })),
        Some(json!("stable result")),
    );
    let mut fresh_ref = CatalogProjectionState::with_boot_id("boot-t7-fresh");
    let expected_settled_tag = tag_of(&fresh_ref.project_entry("sess-settled", &settled_entry, 0));
    assert!(expected_settled_tag.starts_with("sha256:"));

    for i in 0..4_200usize {
        let e = make_tool_call(
            &format!("tc-cap-{i}"),
            "Running task",
            ToolCallStatus::InProgress,
            Vec::new(),
            None,
            Some(json!(format!("payload-{i}"))),
        );
        let projected = projector.project_entry("sess-cap", &e, i as u64);
        assert!(tag_of(&projected).starts_with("live:"));
    }

    // After triggering eviction above 4,096 entries:
    // 1) Settled content-hash detailTag remains strictly deterministic and unchanged.
    let settled_after_cap = tag_of(&projector.project_entry("sess-settled", &settled_entry, 0));
    assert_eq!(settled_after_cap, expected_settled_tag);

    // 2) Snapshot and detail pagination continue working cleanly and produce schema-valid frames.
    let post_cap_entries = vec![settled_entry.clone(), running_b];
    let snap = make_snapshot("sess-post-cap", post_cap_entries.clone());
    let snap_shell = make_shell("session.snapshot", "snap-post-cap", Some("sub-pc"));
    let cat_snap = projector
        .build_catalog_snapshot(&snap, &snap_shell)
        .expect("snapshot after 4096 cap eviction");
    validate_envelope_strict(&schema, &snap_shell.wrap(&cat_snap));
    assert_eq!(cat_snap.entries.len(), 2);

    let det_target = DetailTarget::Entry {
        entry_id: "tc-settled-ref".to_string(),
        trace_entry_id: None,
    };
    let det_shell = make_shell("session.entry.detail.result", "det-post-cap", Some("r-pc"));
    let det = projector
        .build_entry_detail_page(
            "sess-post-cap",
            &det_target,
            DetailSourceRef::Entry {
                entry: &settled_entry,
                entry_id: "tc-settled-ref",
                trace_entry_id: None,
            },
            None,
            None,
            None,
            &det_shell,
        )
        .expect("detail page after 4096 cap eviction");
    validate_envelope_strict(&schema, &det_shell.wrap(&det));
    assert_eq!(det.detail_tag, expected_settled_tag);
    assert_eq!(det.items.len(), 2);
}
