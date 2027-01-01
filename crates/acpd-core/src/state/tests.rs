use std::path::PathBuf;

use serde_json::Value;

use crate::acp::{ParsedSessionUpdate, SessionNewResult, SessionPromptResult, ToolCallStatus};

use super::*;
use crate::acp::{
    parse_session_update, ContentBlock, GrokAskUserQuestionParams, InitializeResult, JsonRpcFrame,
    SessionUpdateNotification,
};
use crate::hub::TranscriptDeltaOp;

fn fixtures_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("spec")
        .join("fixtures")
}

#[test]
fn golden_conformance_agy_session_fixture() {
    let ndjson = std::fs::read_to_string(fixtures_dir().join("agy_session.ndjson"))
        .expect("read agy_session.ndjson");
    let expected: Value = serde_json::from_str(
        &std::fs::read_to_string(fixtures_dir().join("agy_session.expected.json"))
            .expect("read agy_session.expected.json"),
    )
    .expect("parse expected json");

    let frames: Vec<JsonRpcFrame> = ndjson
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("valid frame"))
        .collect();

    // Frame 0: initialize result.
    let init: InitializeResult =
        serde_json::from_value(frames[0].result.clone().unwrap()).expect("init");
    assert_eq!(
        init.protocol_version,
        expected["initialize"]["protocolVersion"]
    );
    assert_eq!(
        init.agent_info.as_ref().map(|i| i.name.as_str()),
        expected["initialize"]["agentName"].as_str()
    );
    assert_eq!(
        init.resolved_version(),
        expected["initialize"]["agentVersion"].as_str()
    );
    assert_eq!(
        init.supports_load_session(),
        expected["initialize"]["loadSession"]
    );
    assert_eq!(
        init.supports_logout(),
        expected["initialize"]["supportsLogout"]
    );
    let prompt_caps = init.prompt_capabilities();
    assert_eq!(
        prompt_caps.image,
        expected["initialize"]["promptCapabilities"]["image"]
    );
    assert_eq!(
        prompt_caps.audio,
        expected["initialize"]["promptCapabilities"]["audio"]
    );
    assert_eq!(
        prompt_caps.embedded_context,
        expected["initialize"]["promptCapabilities"]["embeddedContext"]
    );
    for cap_key in ["list", "load", "resume", "close", "fork"] {
        assert_eq!(
            init.has_session_capability(cap_key),
            expected["initialize"]["sessionCapabilities"][cap_key]
        );
    }
    let auth_ids: Vec<&str> = init.auth_methods.iter().map(|a| a.id.as_str()).collect();
    assert_eq!(auth_ids, vec!["oauth-personal", "gemini-api-key"]);

    // Frame 1: session/new result.
    let sess_new: SessionNewResult =
        serde_json::from_value(frames[1].result.clone().unwrap()).expect("session/new");
    let now = "2026-12-11T00:00:00Z";
    let mut state = SessionState::new(
        "local-sess-1",
        Some("node-1".to_string()),
        None,
        "/workspace/polyglot",
        "agy",
        "New Session",
        now,
    );
    state.apply_session_new(&sess_new, now);

    // Frames 2..=13: session/update notifications.
    for frame in &frames[2..=13] {
        let notif: SessionUpdateNotification =
            serde_json::from_value(frame.params.clone().unwrap()).expect("notif");
        let parsed = parse_session_update(&notif.update);
        state.apply_update(&parsed, now);
    }

    // Frames 14..=15: session/prompt results.
    for frame in &frames[14..=15] {
        let prompt_res: SessionPromptResult =
            serde_json::from_value(frame.result.clone().unwrap()).expect("prompt result");
        state.apply_turn_result(&prompt_res, now, None);
    }

    let exp_sess = &expected["session"];
    assert_eq!(
        state.acp_session_id.as_deref(),
        exp_sess["acpSessionId"].as_str()
    );
    assert_eq!(state.header.title, exp_sess["title"].as_str().unwrap());
    assert_eq!(
        state.header.active_tier_label.as_deref(),
        exp_sess["activeTierLabel"].as_str()
    );
    assert_eq!(
        state.header.current_model_id.as_deref(),
        exp_sess["currentModelId"].as_str()
    );
    assert_eq!(
        state.header.current_model_label.as_deref(),
        exp_sess["currentModelLabel"].as_str()
    );
    assert_eq!(
        state.header.current_thought_level_label.as_deref(),
        exp_sess["currentThoughtLevel"].as_str()
    );
    assert_eq!(
        state.header.current_mode_id.as_deref(),
        exp_sess["currentModeId"].as_str()
    );

    let cmd_names: Vec<&str> = state
        .available_commands
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(cmd_names, vec!["goal", "compact", "plan"]);

    assert_eq!(state.usage.context_used, exp_sess["usage"]["contextUsed"]);
    assert_eq!(state.usage.context_size, exp_sess["usage"]["contextSize"]);
    let turn_u = state.usage.last_turn_usage.as_ref().expect("turn usage");
    assert_eq!(turn_u.input_tokens, Some(17843));
    assert_eq!(turn_u.output_tokens, Some(117));
    assert_eq!(turn_u.cached_read_tokens, Some(13021));
    assert_eq!(turn_u.cached_write_tokens, Some(0));
    assert_eq!(turn_u.thought_tokens, Some(79));
    assert_eq!(turn_u.total_tokens, Some(30981));

    assert_eq!(state.plan.len(), 2);
    assert_eq!(state.plan[0].content, "Inspect README.md");
    assert_eq!(state.plan[0].status, "completed");
    assert_eq!(state.plan[0].priority.as_deref(), Some("high"));
    assert_eq!(state.plan[1].content, "Reply with heading");
    assert_eq!(state.plan[1].status, "in_progress");

    assert_eq!(state.entries.len(), 3);
    match &state.entries[0] {
        TranscriptEntry::Thought { text, .. } => {
            assert_eq!(text, "Let me read README.md first.");
        }
        other => panic!("expected Thought, got {other:?}"),
    }
    match &state.entries[1] {
        TranscriptEntry::ToolCall {
            tool_call_id,
            title,
            kind,
            status,
            locations,
            content,
            ..
        } => {
            assert_eq!(tool_call_id, "call_57770969653891953");
            assert_eq!(title, "File /workspace/polyglot/README.md");
            assert_eq!(kind.as_deref(), Some("read"));
            assert_eq!(*status, ToolCallStatus::Completed);
            assert_eq!(locations.len(), 1);
            assert_eq!(locations[0].path, "/workspace/polyglot/README.md");
            match &content[0] {
                ToolCallContent::Content {
                    content: ContentBlock::Text { text },
                } => assert_eq!(text, "1: # Polyglot"),
                other => panic!("expected text content block, got {other:?}"),
            }
        }
        other => panic!("expected ToolCall, got {other:?}"),
    }
    match &state.entries[2] {
        TranscriptEntry::AssistantMessage {
            text, is_streaming, ..
        } => {
            assert_eq!(text, "The heading is `# Polyglot`.");
            assert!(!is_streaming);
        }
        other => panic!("expected AssistantMessage, got {other:?}"),
    }

    assert_eq!(state.unknown_updates_ignored, vec!["future_agent_update"]);
    assert_eq!(
        state.turn_stop_reasons,
        vec![StopReason::EndTurn, StopReason::Cancelled]
    );
}

#[test]
fn golden_conformance_extensions_stream_fixture() {
    let ndjson = std::fs::read_to_string(fixtures_dir().join("extensions_stream.ndjson"))
        .expect("read extensions_stream.ndjson");
    let expected: Value = serde_json::from_str(
        &std::fs::read_to_string(fixtures_dir().join("extensions_stream.expected.json"))
            .expect("read extensions_stream.expected.json"),
    )
    .expect("parse expected json");
    let exp_frames = expected["expectedFrames"].as_array().unwrap();

    let frames: Vec<JsonRpcFrame> = ndjson
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("valid frame"))
        .collect();
    assert_eq!(frames.len(), exp_frames.len());

    for (idx, (frame, exp)) in frames.iter().zip(exp_frames.iter()).enumerate() {
        if frame.is_request() {
            assert_eq!(frame.method.as_deref(), Some("_x.ai/ask_user_question"));
            let ask: GrokAskUserQuestionParams =
                serde_json::from_value(frame.params.clone().unwrap()).unwrap();
            assert_eq!(exp["kind"], "grok_ask_user_question");
            assert_eq!(ask.session_id.as_deref(), exp["sessionId"].as_str());
            assert_eq!(ask.tool_call_id.as_deref(), exp["toolCallId"].as_str());
            assert_eq!(
                ask.questions.len() as u64,
                exp["questionCount"].as_u64().unwrap()
            );
            continue;
        }

        let notif: SessionUpdateNotification =
            serde_json::from_value(frame.params.clone().unwrap()).unwrap();
        assert_eq!(
            notif.session_id,
            exp["sessionId"].as_str().unwrap(),
            "frame {idx}"
        );
        let parsed = parse_session_update(&notif.update);
        let serialized = serde_json::to_value(&parsed).unwrap();
        assert_eq!(serialized["updateKind"], exp["kind"], "frame {idx}");

        match parsed {
            ParsedSessionUpdate::GoalUpdate { goal } => {
                let eg = &exp["goal"];
                assert_eq!(
                    serde_json::to_value(goal.status).unwrap(),
                    eg["status"],
                    "frame {idx}"
                );
                if let Some(obj) = eg["objective"].as_str() {
                    assert_eq!(goal.objective.as_deref(), Some(obj));
                }
                if let Some(phase) = eg["phase"].as_str() {
                    assert_eq!(goal.phase.as_deref(), Some(phase));
                }
                if let Some(tu) = eg["tokensUsed"].as_u64() {
                    assert_eq!(goal.tokens_used, Some(tu));
                }
                if let Some(tb) = eg["tokenBudget"].as_u64() {
                    assert_eq!(goal.token_budget, Some(tb));
                }
                if let Some(sec) = eg["timeUsedSeconds"].as_u64() {
                    assert_eq!(goal.time_used_seconds, Some(sec));
                }
                if let Some(reason) = eg["reason"].as_str() {
                    assert_eq!(goal.reason.as_deref(), Some(reason));
                }
            }
            ParsedSessionUpdate::SubagentActivity {
                subagent_id,
                description,
                is_active,
                status,
                tokens_used,
            } => {
                assert_eq!(subagent_id, exp["subagentId"].as_str().unwrap());
                assert_eq!(is_active, exp["isActive"].as_bool().unwrap());
                if let Some(d) = exp["description"].as_str() {
                    assert_eq!(description.as_deref(), Some(d));
                }
                if let Some(st) = exp["status"].as_str() {
                    assert_eq!(status.as_deref(), Some(st));
                }
                if let Some(tu) = exp["tokensUsed"].as_u64() {
                    assert_eq!(tokens_used, Some(tu));
                }
            }
            ParsedSessionUpdate::TurnCompleted {
                prompt_id,
                stop_reason,
                elapsed_ms,
                usage,
            } => {
                assert_eq!(prompt_id.as_deref(), exp["promptId"].as_str());
                assert_eq!(
                    serde_json::to_value(stop_reason).unwrap(),
                    exp["stopReason"]
                );
                assert_eq!(elapsed_ms, exp["elapsedMs"].as_u64());
                let u = usage.expect("usage");
                assert_eq!(u.input_tokens, Some(327602));
                assert_eq!(u.output_tokens, Some(2072));
                assert_eq!(u.cached_read_tokens, Some(280832));
                assert_eq!(u.cached_write_tokens, Some(128));
                assert_eq!(u.thought_tokens, Some(1264));
                assert_eq!(u.total_tokens, Some(329674));
            }
            ParsedSessionUpdate::AgentMessageChunk {
                text,
                message_id,
                phase,
                ..
            } => {
                assert_eq!(text, exp["text"].as_str().unwrap());
                assert_eq!(message_id.as_deref(), exp["messageId"].as_str());
                assert_eq!(phase.as_deref(), exp["phase"].as_str());
            }
            ParsedSessionUpdate::ToolCallUpdate {
                tool_call_id,
                status,
                terminal_meta_id,
                terminal_output_delta,
                terminal_exit_code,
                ..
            } => {
                assert_eq!(tool_call_id, exp["toolCallId"].as_str().unwrap());
                assert_eq!(
                    serde_json::to_value(status.unwrap()).unwrap(),
                    exp["status"]
                );
                assert_eq!(terminal_meta_id.as_deref(), exp["terminalMetaId"].as_str());
                if let Some(d) = exp["terminalOutputDelta"].as_str() {
                    assert_eq!(terminal_output_delta.as_deref(), Some(d));
                }
                if let Some(ec) = exp["terminalExitCode"].as_i64() {
                    assert_eq!(terminal_exit_code, Some(ec as i32));
                }
            }
            ParsedSessionUpdate::SessionInfoUpdate {
                title,
                thread_status,
                goal,
            } => {
                assert_eq!(title.as_deref(), exp["title"].as_str());
                assert_eq!(thread_status.as_deref(), exp["threadStatus"].as_str());
                let g = goal.expect("goal");
                assert_eq!(g.objective.as_deref(), exp["goal"]["objective"].as_str());
                assert_eq!(g.tokens_used, exp["goal"]["tokensUsed"].as_u64());
                assert_eq!(g.token_budget, exp["goal"]["tokenBudget"].as_u64());
            }
            other => panic!("unexpected frame {idx}: {other:?}"),
        }
    }
}

#[test]
fn parses_tool_call_status_aliases_and_infers_terminal_exit_status() {
    let done_update = parse_session_update(&serde_json::json!({
        "sessionUpdate": "tool_call_update",
        "toolCallId": "tc_alias_1",
        "status": "done"
    }));
    assert!(matches!(
        done_update,
        ParsedSessionUpdate::ToolCallUpdate {
            status: Some(ToolCallStatus::Completed),
            ..
        }
    ));

    let cancelled_update = parse_session_update(&serde_json::json!({
        "sessionUpdate": "tool_call_update",
        "toolCallId": "tc_alias_2",
        "status": "cancelled"
    }));
    assert!(matches!(
        cancelled_update,
        ParsedSessionUpdate::ToolCallUpdate {
            status: Some(ToolCallStatus::Failed),
            ..
        }
    ));

    let term_exit_update = parse_session_update(&serde_json::json!({
        "sessionUpdate": "tool_call_update",
        "toolCallId": "tc_term_1",
        "_meta": { "terminal_exit": { "terminal_id": "term_1", "exit_code": 0 } }
    }));
    assert!(matches!(
        term_exit_update,
        ParsedSessionUpdate::ToolCallUpdate {
            status: Some(ToolCallStatus::Completed),
            terminal_exit_code: Some(0),
            ..
        }
    ));
}

#[test]
fn apply_turn_result_settles_lingering_in_progress_tool_calls() {
    let now = "2026-12-14T16:50:00Z";
    let mut state = SessionState::new("s_bg", None, None, "/repo", "agy", "Test", now);
    state.apply_update(
        &ParsedSessionUpdate::ToolCall {
            tool_call_id: "bg_cmd_1".to_string(),
            title: "hostname".to_string(),
            kind: Some("execute".to_string()),
            status: ToolCallStatus::InProgress,
            locations: vec![],
            content: vec![],
            raw_input: None,
            raw_output: None,
            is_background_meta: false,
            subagent_id: None,
        },
        now,
    );
    state.apply_update(
        &ParsedSessionUpdate::AgentMessageChunk {
            text: "All done!".to_string(),
            message_id: None,
            phase: None,
            subagent_id: None,
        },
        now,
    );

    let ops = state.apply_turn_result(
        &SessionPromptResult {
            stop_reason: StopReason::EndTurn,
            usage: None,
            meta: None,
        },
        now,
        Some(1200),
    );

    assert!(ops.iter().any(|op| matches!(
        op,
        TranscriptDeltaOp::ToolCallPatch {
            tool_call_id,
            status: Some(ToolCallStatus::Completed),
            ..
        } if tool_call_id == "bg_cmd_1"
    )));
    assert!(ops.iter().any(|op| matches!(
        op,
        TranscriptDeltaOp::EntryFinalize {
            is_streaming: false,
            ..
        }
    )));
    assert!(matches!(
        &state.entries[0],
        TranscriptEntry::ToolCall {
            status: ToolCallStatus::Completed,
            ..
        }
    ));
    assert!(matches!(
        &state.entries[1],
        TranscriptEntry::AssistantMessage {
            is_streaming: false,
            ..
        }
    ));

    // Cancelled turn settles unresolved tool calls as Failed.
    state.apply_update(
        &ParsedSessionUpdate::ToolCall {
            tool_call_id: "bg_cmd_2".to_string(),
            title: "sleep 60".to_string(),
            kind: Some("execute".to_string()),
            status: ToolCallStatus::InProgress,
            locations: vec![],
            content: vec![],
            raw_input: None,
            raw_output: None,
            is_background_meta: false,
            subagent_id: None,
        },
        now,
    );
    state.apply_turn_result(
        &SessionPromptResult {
            stop_reason: StopReason::Cancelled,
            usage: None,
            meta: None,
        },
        now,
        Some(500),
    );
    assert!(matches!(
        state.entries.last(),
        Some(TranscriptEntry::ToolCall {
            status: ToolCallStatus::Failed,
            ..
        })
    ));
}

#[test]
fn apply_session_new_extracts_model_from_models_field_when_config_options_empty() {
    let now = "2026-12-15T07:00:00Z";
    let mut state = SessionState::new(
        "sess-models-fallback",
        None,
        None,
        "/repo",
        "codex",
        "Test",
        now,
    );
    let res = SessionNewResult {
        session_id: "acp-codex-1".to_string(),
        models: Some(serde_json::json!({
            "currentModelId": "gpt-5-codex",
            "availableModels": [
                { "modelId": "gpt-5-codex", "name": "6.2 Sol" }
            ]
        })),
        modes: None,
        config_options: vec![],
        meta: None,
    };
    state.apply_session_new(&res, now);
    assert_eq!(
        state.header.current_model_id.as_deref(),
        Some("gpt-5-codex")
    );
    assert_eq!(state.header.current_model_label.as_deref(), Some("6.2 Sol"));
}

#[test]
fn golden_conformance_grouped_config_options_fixture() {
    let dir = fixtures_dir();
    let raw = std::fs::read_to_string(dir.join("grouped_config_options.ndjson"))
        .expect("grouped_config_options.ndjson");
    let expected: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(dir.join("grouped_config_options.expected.json"))
            .expect("grouped_config_options.expected.json"),
    )
    .expect("valid expected JSON");

    let frames: Vec<JsonRpcFrame> = raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("valid JSON-RPC frame"))
        .collect();
    assert_eq!(frames.len(), 3);

    let sess_new: SessionNewResult =
        serde_json::from_value(frames[1].result.clone().unwrap()).expect("session/new");
    let now = "2026-12-16T00:00:00Z";
    let mut state = SessionState::new(
        "local-grouped-1",
        None,
        None,
        "/workspace/demo",
        "custom-grouped",
        "Grouped Test",
        now,
    );
    state.apply_session_new(&sess_new, now);

    let exp_new = &expected["afterSessionNew"];
    assert_eq!(
        state.acp_session_id.as_deref(),
        exp_new["acpSessionId"].as_str()
    );
    assert_eq!(
        state.header.current_model_id.as_deref(),
        exp_new["currentModelId"].as_str()
    );
    assert_eq!(
        state.header.current_model_label.as_deref(),
        exp_new["currentModelLabel"].as_str()
    );
    assert_eq!(
        state.header.current_thought_level_label.as_deref(),
        exp_new["currentThoughtLevel"].as_str()
    );
    let exp_opts = exp_new["configOptions"].as_array().unwrap();
    assert_eq!(state.config_options.len(), exp_opts.len());
    for (actual, exp) in state.config_options.iter().zip(exp_opts.iter()) {
        assert_eq!(actual.id, exp["id"].as_str().unwrap());
        let exp_choices = exp["options"].as_array().unwrap();
        assert_eq!(actual.options.len(), exp_choices.len());
        for (ac, ec) in actual.options.iter().zip(exp_choices.iter()) {
            assert_eq!(ac.value, ec["value"].as_str().unwrap());
            assert_eq!(ac.name, ec["name"].as_str().unwrap());
            assert_eq!(ac.group.as_deref(), ec["group"].as_str());
        }
    }

    let notif: SessionUpdateNotification =
        serde_json::from_value(frames[2].params.clone().unwrap()).expect("notif");
    let parsed = parse_session_update(&notif.update);
    state.apply_update(&parsed, now);

    let exp_upd = &expected["afterConfigUpdate"];
    assert_eq!(
        state.header.current_model_id.as_deref(),
        exp_upd["currentModelId"].as_str()
    );
    assert_eq!(
        state.header.current_model_label.as_deref(),
        exp_upd["currentModelLabel"].as_str()
    );
    let model_opt = state
        .config_options
        .iter()
        .find(|o| o.id == "model")
        .expect("model config option");
    let exp_model_choices = exp_upd["modelOptions"].as_array().unwrap();
    assert_eq!(model_opt.options.len(), exp_model_choices.len());
    for (ac, ec) in model_opt.options.iter().zip(exp_model_choices.iter()) {
        assert_eq!(ac.value, ec["value"].as_str().unwrap());
        assert_eq!(ac.name, ec["name"].as_str().unwrap());
        assert_eq!(ac.group.as_deref(), ec["group"].as_str());
    }
}

#[test]
fn placeholder_title_derives_first_prompt_and_upgrades_on_session_info_update() {
    let now = "2026-12-16T08:00:00Z";
    assert!(is_placeholder_title("Untitled session"));
    assert!(is_placeholder_title("New Desktop Session"));
    assert!(is_placeholder_title("新建会话"));

    let mut state = SessionState::new(
        "sess-title-flow",
        None,
        None,
        "/workspace/demo",
        "agy",
        "Untitled session",
        now,
    );

    let ops = state.apply_user_prompt(
        "Investigate relay title sync\nmore details",
        now,
        false,
        None,
        None,
        None,
    );
    assert_eq!(state.header.title, "Investigate relay title sync");
    assert!(state.header.custom_title.is_none());
    assert!(ops.iter().any(|op| matches!(
        op,
        TranscriptDeltaOp::TitleUpdate { title } if title == "Investigate relay title sync"
    )));

    // Even if a second prompt is sent before the delayed AI title arrives,
    // the fallback title still upgrades cleanly while custom_title is None.
    state.apply_user_prompt(
        "Also check placeholder parity",
        now,
        false,
        None,
        None,
        None,
    );
    let title_ops = state.apply_update(
        &ParsedSessionUpdate::SessionInfoUpdate {
            title: Some("Fix Remote Title Sync".to_string()),
            thread_status: None,
            goal: None,
        },
        now,
    );
    assert_eq!(state.header.title, "Fix Remote Title Sync");
    assert!(title_ops.iter().any(|op| matches!(
        op,
        TranscriptDeltaOp::TitleUpdate { title } if title == "Fix Remote Title Sync"
    )));

    // Once upgraded (non-fallback) and >1 prompt, subsequent random updates do not overwrite.
    let ignored = state.apply_update(
        &ParsedSessionUpdate::SessionInfoUpdate {
            title: Some("Unrelated Later Title".to_string()),
            thread_status: None,
            goal: None,
        },
        now,
    );
    assert!(ignored.is_empty());
    assert_eq!(state.header.title, "Fix Remote Title Sync");
}

#[test]
fn landed_trace_snapshot_is_self_contained_immutable_and_lands_tool_only_turns() {
    use crate::acp::ToolCallStatus;
    use crate::hub::BranchLandedBy;

    let now = "2026-12-17T06:00:00Z";
    let mut st = SessionState::new(
        "s-trace",
        None,
        None,
        "/tmp/acme/demo-app",
        "agy",
        "Trace Snapshot Session",
        now,
    );
    let (anchor_id, _) = st.append_broadcast_anchor_prompt("Inspect recent sessions", now);

    // 1. Unstarted branch (zero assistant, zero thought, zero tool) MUST still fail with EmptyBranch.
    st.create_side_branch(
        "br_empty".to_string(),
        anchor_id.clone(),
        "agy".to_string(),
        None,
        None,
        now,
    );
    assert!(st.branch_summarization_stats("br_empty", None).is_none());
    assert_eq!(
        st.try_land_side_branch("br_empty", None, None, false, None, None, None, now),
        Err(BranchLandError::EmptyBranch("br_empty".to_string()))
    );

    // 2. Tool-only + thought-only branch (zero final prose) IS an executed logical Turn and MUST
    //    land cleanly with its frozen `landed_trace` snapshot + model metadata from Thought (`ADR 0003 §2.3`).
    st.create_side_branch(
        "br_tool_only".to_string(),
        anchor_id,
        "agy".to_string(),
        None,
        None,
        now,
    );
    st.apply_branch_thought_chunk_with_model(
        "br_tool_only",
        "agy",
        Some("gemini-4-neon".to_string()),
        Some("Gemini 4 Neon".to_string()),
        "Checking session list via MCP.",
        now,
    );
    st.apply_branch_tool_call(
        "br_tool_only",
        "agy",
        "tc-list-1",
        "MCP Tool polyglot_list_sessions",
        &Some("execute".to_string()),
        ToolCallStatus::Failed,
        &[],
        &[],
        &Some(serde_json::json!({ "ToolName": "polyglot_list_sessions" })),
        &Some(serde_json::json!({ "error": "permission denied" })),
        now,
    );
    st.finalize_branch_streaming("br_tool_only", now);

    let stats = st
        .branch_summarization_stats("br_tool_only", None)
        .expect("tool-only turn must be landable");
    assert_eq!(stats.assistant_turns, 0);
    assert!(!stats.needs_summarization);

    let outcome = st
        .try_land_side_branch(
            "br_tool_only",
            None,
            None,
            false,
            None,
            Some(BranchLandedBy::User),
            None,
            now,
        )
        .expect("tool-only turn lands cleanly");

    match &outcome.summary_entry {
        TranscriptEntry::AssistantMessage {
            text,
            model_id,
            model_label,
            summary_of_branch_id,
            landed_trace,
            ..
        } => {
            assert_eq!(text, "");
            assert_eq!(model_id.as_deref(), Some("gemini-4-neon"));
            assert_eq!(model_label.as_deref(), Some("Gemini 4 Neon"));
            assert_eq!(summary_of_branch_id.as_deref(), Some("br_tool_only"));
            assert_eq!(landed_trace.len(), 2);
            assert!(matches!(
                &landed_trace[0],
                TranscriptEntry::Thought {
                    text,
                    branch_id: None,
                    detached: false,
                    ..
                } if text == "Checking session list via MCP."
            ));
            assert!(matches!(
                &landed_trace[1],
                TranscriptEntry::ToolCall {
                    tool_call_id,
                    branch_id: None,
                    detached: false,
                    ..
                } if tool_call_id == "tc-list-1"
            ));
        }
        other => panic!("expected landed AssistantMessage, got {other:?}"),
    }

    // 3. Immutability invariant: pruning the side branch later OR appending new turns MUST NOT
    //    mutate or detach the frozen `landed_trace` on the mainline entry!
    let _ = st.prune_side_branch("br_tool_only", "2026-12-17T06:05:00Z");
    let mainline_landed = st
        .entries
        .iter()
        .find(|e| entry_id_of(e) == outcome.summary_entry_id)
        .expect("mainline landed entry still exists");
    match mainline_landed {
        TranscriptEntry::AssistantMessage {
            detached,
            landed_trace,
            ..
        } => {
            assert!(!detached);
            assert_eq!(landed_trace.len(), 2);
            assert!(landed_trace.iter().all(|t| !entry_is_detached(t)));
        }
        other => panic!("expected AssistantMessage, got {other:?}"),
    }
}

#[test]
fn latest_branch_turn_helpers_scope_to_current_turn_and_flag_failed_tool_only() {
    use crate::acp::ToolCallStatus;

    let now = "2026-12-17T12:00:00Z";
    let mut st = SessionState::new(
        "s-branch-turn-scope",
        None,
        None,
        "/tmp/demo",
        "agy",
        "Branch Turn Scope",
        now,
    );
    let (anchor_id, _) = st.append_broadcast_anchor_prompt("Inspect history", now);
    st.create_side_branch(
        "br_scope".to_string(),
        anchor_id,
        "agy".to_string(),
        None,
        None,
        now,
    );

    // Turn 1: produces assistant reply
    st.apply_branch_message_chunk("br_scope", "agy", "Turn 1 reply", now);
    assert!(st.has_branch_assistant_reply("br_scope"));
    assert!(!st.has_branch_failed_tool_call("br_scope"));

    // Turn 2: follow-up prompt where a tool fails and zero prose is emitted
    let _ = st.apply_branch_user_prompt("br_scope", "Now run shell command".to_string(), now);
    st.apply_branch_tool_call(
        "br_scope",
        "agy",
        "tc-deny-1",
        "Get-ChildItem",
        &Some("execute".to_string()),
        ToolCallStatus::Failed,
        &[],
        &[],
        &None,
        &Some(serde_json::json!({ "error": "permission denied" })),
        now,
    );
    assert!(!st.has_branch_assistant_reply("br_scope"));
    assert!(st.has_branch_failed_tool_call("br_scope"));
}

#[test]
fn compaction_update_and_cache_rollup_track_lifecycle_and_budget() {
    let now = "2026-12-19T00:00:00Z";
    let mut st = SessionState::new(
        "sess_compact_1",
        None,
        None,
        "/workspace/demo",
        "agy",
        "Compaction Test",
        now,
    );

    // 1. Usage update with cost & effective limit.
    let u_raw = serde_json::json!({
        "sessionUpdate": "usage_update",
        "used": 180000,
        "size": 1048576,
        "cost": { "amount": 0.42, "currency": "USD" },
        "_meta": { "autoCompactLimit": 250000 }
    });
    let ops = st.apply_update(&parse_session_update(&u_raw), now);
    assert_eq!(ops.len(), 1);
    assert_eq!(st.usage.context_used, 180_000);
    assert_eq!(st.usage.context_size, 1_048_576);
    assert_eq!(st.usage.effective_compact_limit, Some(250_000));
    assert_eq!(st.usage.cost_amount, Some(0.42));
    assert_eq!(st.usage.cost_currency.as_deref(), Some("USD"));

    // 2. Compaction in_progress -> completed upserts a single boundary entry.
    let c_start = serde_json::json!({
        "sessionUpdate": "compaction_update",
        "compactionId": "cmp-1",
        "status": "in_progress",
        "trigger": "auto",
        "tokensBefore": 180000
    });
    let start_ops = st.apply_update(&parse_session_update(&c_start), now);
    assert!(st.usage.compaction_in_progress);
    assert!(start_ops
        .iter()
        .any(|o| matches!(o, TranscriptDeltaOp::EntryAppend { .. })));

    let c_done = serde_json::json!({
        "sessionUpdate": "compaction_update",
        "compactionId": "cmp-1",
        "status": "completed",
        "trigger": "auto",
        "summary": "Retained architecture decisions.",
        "tokensBefore": 180000,
        "tokensAfter": 24000
    });
    let done_ops = st.apply_update(&parse_session_update(&c_done), now);
    assert!(!st.usage.compaction_in_progress);
    assert_eq!(st.usage.context_used, 24_000);
    assert!(done_ops.iter().any(
        |o| matches!(o, TranscriptDeltaOp::EntryUpdate { entry_id, .. } if entry_id == "cmp-1")
    ));
    assert_eq!(st.entries.len(), 1);

    // 3. CompactionPolicy resolves absolute & percentage limits + native env format.
    let policy_abs = crate::hub::CompactionPolicy {
        post_turn_auto_compact: true,
        budget_tokens: Some(200_000),
        budget_percent: Some(50),
        forward_native_env: true,
    };
    assert_eq!(policy_abs.resolve_effective_limit(1_048_576), Some(200_000));
    assert_eq!(
        policy_abs.to_provider_env_value(true, 1_048_576).as_deref(),
        Some("200000")
    );
    let policy_pct = crate::hub::CompactionPolicy {
        post_turn_auto_compact: true,
        budget_tokens: None,
        budget_percent: Some(25),
        forward_native_env: true,
    };
    assert_eq!(policy_pct.resolve_effective_limit(1_000_000), Some(250_000));
    assert_eq!(
        policy_pct.to_provider_env_value(true, 1_000_000).as_deref(),
        Some("25%")
    );
    assert_eq!(
        policy_pct
            .to_provider_env_value(false, 1_000_000)
            .as_deref(),
        Some("250000")
    );
}

#[test]
fn acp_compaction_update_parses_content_block_summary_summary_chunks_and_optional_status_patch() {
    let now = "2026-12-20T05:30:00Z";
    let mut state = SessionState::new(
        "s-acp-spec-compact",
        None,
        None,
        "/tmp/acme/demo-app",
        "agy",
        "ACP Spec Compaction",
        now,
    );
    state.usage.context_used = 180_000;
    state.usage.context_size = 1_000_000;

    // 1. Start compaction (status: in_progress).
    let start = crate::acp::parse_session_update(&serde_json::json!({
        "sessionUpdate": "compaction_update",
        "compactionId": "cmp-42",
        "status": "in_progress",
        "trigger": "auto"
    }));
    state.apply_update(&start, now);
    assert!(state.usage.compaction_in_progress);

    // 2. Stream summary chunks incrementally via `compaction_summary_chunk`.
    let chunk1 = crate::acp::parse_session_update(&serde_json::json!({
        "sessionUpdate": "compaction_summary_chunk",
        "compactionId": "cmp-42",
        "content": { "type": "text", "text": "Part 1. " }
    }));
    let chunk2 = crate::acp::parse_session_update(&serde_json::json!({
        "sessionUpdate": "compaction_summary_chunk",
        "compactionId": "cmp-42",
        "content": { "type": "text", "text": "Part 2." }
    }));
    state.apply_update(&chunk1, now);
    state.apply_update(&chunk2, now);

    // 3. Patch update omitting `status` must preserve `InProgress` (never prematurely mark completed).
    let patch_no_status = crate::acp::parse_session_update(&serde_json::json!({
        "sessionUpdate": "compaction_update",
        "compactionId": "cmp-42",
        "tokensBefore": 180000
    }));
    state.apply_update(&patch_no_status, now);
    assert!(state.usage.compaction_in_progress);
    assert!(matches!(
        state.entries.last(),
        Some(TranscriptEntry::Compaction {
            status: crate::acp::CompactionStatus::InProgress,
            summary: Some(s),
            ..
        }) if s == "Part 1. Part 2."
    ));

    // 4. Final `compaction_update` carrying official `ContentBlock[]` summary replaces streamed chunks.
    let done = crate::acp::parse_session_update(&serde_json::json!({
        "sessionUpdate": "compaction_update",
        "compactionId": "cmp-42",
        "status": "completed",
        "summary": [
            { "type": "text", "text": "Kept architecture invariants." },
            { "type": "text", "text": "Dropped superseded logs." }
        ],
        "tokensAfter": 22000
    }));
    state.apply_update(&done, now);
    assert!(!state.usage.compaction_in_progress);
    assert_eq!(state.usage.context_used, 22_000);
    assert!(matches!(
        state.entries.last(),
        Some(TranscriptEntry::Compaction {
            id,
            status: crate::acp::CompactionStatus::Completed,
            summary: Some(s),
            tokens_before: Some(180_000),
            tokens_after: Some(22_000),
            ..
        }) if id == "cmp-42" && s == "Kept architecture invariants.\nDropped superseded logs."
    ));
}

#[test]
fn finalize_open_entries_settles_lingering_in_progress_compaction() {
    let now = "2026-12-20T01:20:00Z";
    let mut state = SessionState::new(
        "s-compact-finalize",
        None,
        None,
        "/tmp/acme/demo-app",
        "agy",
        "Compact Finalize",
        now,
    );
    state.apply_compaction_transition(
        Some("compact_1"),
        Some(crate::acp::CompactionStatus::InProgress),
        crate::acp::CompactionTrigger::Auto,
        None,
        Some(230_000),
        None,
        None,
        now,
    );
    assert!(state.usage.compaction_in_progress);

    let ops = state.finalize_all_open_entries(now, crate::acp::ToolCallStatus::Failed);
    assert!(!state.usage.compaction_in_progress);
    assert!(ops.iter().any(|op| matches!(
        op,
        TranscriptDeltaOp::EntryUpdate {
            entry_id,
            entry: TranscriptEntry::Compaction {
                status: crate::acp::CompactionStatus::Failed,
                ..
            }
        } if entry_id == "compact_1"
    )));
    assert!(ops.iter().any(
        |op| matches!(op, TranscriptDeltaOp::UsageUpdate { usage } if !usage.compaction_in_progress)
    ));
}

#[test]
fn child_completion_entry_preserves_streaming_tail_telemetry_search_and_reset_undo() {
    use crate::acp::{ParsedSessionUpdate, SessionPromptResult, StopReason, TokenUsage};
    use crate::hub::ChildCompletionStatus;

    let t0 = "2026-12-28T09:00:00Z";
    let t1 = "2026-12-28T09:00:01Z";
    let t2 = "2026-12-28T09:00:02Z";
    let t3 = "2026-12-28T09:00:03Z";
    let t4 = "2026-12-28T09:00:04Z";

    let mut state = SessionState::new(
        "parent-state-1",
        Some("node-1".to_string()),
        None,
        "/tmp/acme/demo-app",
        "agy",
        "Parent State",
        t0,
    );

    // 1. Start Turn 1 and stream part 1 of the assistant reply.
    state.apply_user_prompt("Work on Turn 1", t0, false, None, None, None);
    let user_anchor_id = entry_id_of(&state.entries[0]).to_string();
    state.apply_update(
        &ParsedSessionUpdate::AgentMessageChunk {
            text: "Part A ".to_string(),
            message_id: Some("m1".to_string()),
            phase: None,
            subagent_id: None,
        },
        t1,
    );

    // 2. Async ChildCompletion arrives mid-stream: appends structured entry, updates header,
    //    and MUST NOT split the active streaming AssistantMessage.
    let cc_ops = state.append_child_completion(
        "child-99".to_string(),
        Some("Audit Worker".to_string()),
        "node-worker-2".to_string(),
        ChildCompletionStatus::Completed,
        Some("All checks green.".to_string()),
        None,
        t2,
        t2,
    );
    assert_eq!(cc_ops.len(), 1);
    assert!(matches!(
        &cc_ops[0],
        TranscriptDeltaOp::EntryAppend {
            entry: TranscriptEntry::ChildCompletion {
                child_session_id,
                child_title,
                source_node_id,
                status: ChildCompletionStatus::Completed,
                summary,
                error: None,
                ..
            }
        } if child_session_id == "child-99"
            && child_title.as_deref() == Some("Audit Worker")
            && source_node_id == "node-worker-2"
            && summary.as_deref() == Some("All checks green.")
    ));
    assert_eq!(state.header.updated_at.as_deref(), Some(t2));
    assert_eq!(state.header.entry_count, 3);

    // 3. Part B of Turn 1 continues into the SAME streaming AssistantMessage via TextAppend.
    let cont_ops = state.apply_update(
        &ParsedSessionUpdate::AgentMessageChunk {
            text: "Part B".to_string(),
            message_id: Some("m1".to_string()),
            phase: None,
            subagent_id: None,
        },
        t2,
    );
    assert!(matches!(
        cont_ops.as_slice(),
        [TranscriptDeltaOp::TextAppend { delta, .. }] if delta == "Part B"
    ));

    // 4. Turn 1 settles: AssistantMessage finalizes and receives Turn 1 usage & duration.
    let turn1_usage = TokenUsage {
        input_tokens: Some(100),
        output_tokens: Some(40),
        thought_tokens: Some(0),
        cached_read_tokens: Some(0),
        cached_write_tokens: Some(0),
        total_tokens: Some(140),
    };
    state.apply_turn_result(
        &SessionPromptResult {
            stop_reason: StopReason::EndTurn,
            usage: Some(turn1_usage.clone()),
            meta: None,
        },
        t3,
        Some(1200),
    );
    let assistants: Vec<&TranscriptEntry> = state
        .entries
        .iter()
        .filter(|e| matches!(e, TranscriptEntry::AssistantMessage { .. }))
        .collect();
    assert_eq!(
        assistants.len(),
        1,
        "mid-turn ChildCompletion must not split streaming reply"
    );
    assert!(matches!(
        assistants[0],
        TranscriptEntry::AssistantMessage {
            text,
            is_streaming: false,
            turn_usage: Some(u),
            turn_duration_ms: Some(1200),
            ..
        } if text == "Part A Part B" && u == &turn1_usage
    ));

    // 5. A subsequent empty wakeup turn settling right after ChildCompletion must NOT clobber
    //    Turn 1's already-settled AssistantMessage usage/duration.
    let empty_turn_usage = TokenUsage {
        input_tokens: Some(5),
        output_tokens: Some(0),
        thought_tokens: Some(0),
        cached_read_tokens: Some(0),
        cached_write_tokens: Some(0),
        total_tokens: Some(5),
    };
    state.apply_turn_result(
        &SessionPromptResult {
            stop_reason: StopReason::EndTurn,
            usage: Some(empty_turn_usage),
            meta: None,
        },
        t4,
        Some(50),
    );
    assert!(matches!(
        state.entries[1],
        TranscriptEntry::AssistantMessage {
            turn_usage: Some(ref u),
            turn_duration_ms: Some(1200),
            ..
        } if u == &turn1_usage
    ));

    // 6. Searchable text & mainline reset / undo cover ChildCompletion cleanly.
    let search = entry_searchable_text(&state.entries[2]);
    assert!(search.contains("Audit Worker"));
    assert!(search.contains("child-99"));
    assert!(search.contains("All checks green."));

    let reset = state
        .try_reset_mainline(&user_anchor_id, false, t4)
        .expect("reset mainline");
    assert!(!reset.no_op);
    assert!(entry_is_detached(&state.entries[2]));
    assert_eq!(state.header.entry_count, 1);

    let undo = state.undo_mainline_reset(t4).expect("undo reset");
    assert!(!undo.restored_entry_ids.is_empty());
    assert!(!entry_is_detached(&state.entries[2]));
    assert_eq!(state.header.entry_count, 3);

    // 7. Early `TurnCompleted` followed by `apply_turn_result` with a mid-turn `ChildCompletion`
    //    sitting at the end of `entries` still stamps `turn_duration_ms` / `result.usage` and
    //    emits `EntryFinalize` on the Turn 2 assistant message.
    let t5 = "2026-12-28T09:44:00Z";
    let t6 = "2026-12-28T09:44:01Z";
    state.apply_user_prompt("Turn 2 prompt", t5, false, None, None, None);
    state.apply_update(
        &ParsedSessionUpdate::AgentMessageChunk {
            text: "Early completed reply".into(),
            message_id: None,
            phase: None,
            subagent_id: None,
        },
        t5,
    );
    state.append_child_completion(
        "child-100".into(),
        Some("Side Worker".into()),
        "node-worker-2".into(),
        ChildCompletionStatus::Completed,
        Some("Done.".into()),
        None,
        t5,
        t5,
    );
    state.apply_update(
        &ParsedSessionUpdate::TurnCompleted {
            stop_reason: StopReason::EndTurn,
            elapsed_ms: None,
            usage: None,
            prompt_id: None,
        },
        t6,
    );
    let turn2_usage = TokenUsage {
        input_tokens: Some(40),
        output_tokens: Some(15),
        thought_tokens: Some(0),
        cached_read_tokens: Some(0),
        cached_write_tokens: Some(0),
        total_tokens: Some(55),
    };
    let settle_ops = state.apply_turn_result(
        &SessionPromptResult {
            stop_reason: StopReason::EndTurn,
            usage: Some(turn2_usage.clone()),
            meta: None,
        },
        t6,
        Some(888),
    );
    assert!(
        settle_ops.iter().any(|op| matches!(
            op,
            TranscriptDeltaOp::EntryFinalize {
                turn_duration_ms: Some(888),
                turn_usage: Some(u),
                ..
            } if u == &turn2_usage
        )),
        "apply_turn_result must emit EntryFinalize telemetry after early TurnCompleted + mid-turn ChildCompletion: {settle_ops:?}"
    );
    let turn2_assistant = state
        .entries
        .iter()
        .rev()
        .find(|e| matches!(e, TranscriptEntry::AssistantMessage { .. }))
        .expect("turn 2 assistant");
    assert!(matches!(
        turn2_assistant,
        TranscriptEntry::AssistantMessage {
            text,
            turn_usage: Some(u),
            turn_duration_ms: Some(888),
            ..
        } if text == "Early completed reply" && u == &turn2_usage
    ));

    // 8. Early `TurnCompleted` followed by a live-peer turn error (`finalize_open_entries_excluding`
    //    + `clear_turn_completed_assistant_id`) must NOT leak the stale assistant ID into a
    //    subsequent empty suppressed-user-entry wakeup turn.
    let t7 = "2026-12-28T09:45:00Z";
    let t8 = "2026-12-28T09:45:01Z";
    state.apply_user_prompt("Turn 3 prompt", t7, false, None, None, None);
    state.apply_update(
        &ParsedSessionUpdate::AgentMessageChunk {
            text: "Errored turn partial reply".into(),
            message_id: None,
            phase: None,
            subagent_id: None,
        },
        t7,
    );
    let turn3_usage = TokenUsage {
        input_tokens: Some(60),
        output_tokens: Some(20),
        thought_tokens: Some(0),
        cached_read_tokens: Some(0),
        cached_write_tokens: Some(0),
        total_tokens: Some(80),
    };
    state.apply_update(
        &ParsedSessionUpdate::TurnCompleted {
            stop_reason: StopReason::EndTurn,
            elapsed_ms: Some(777),
            usage: Some(turn3_usage.clone()),
            prompt_id: None,
        },
        t7,
    );
    let empty_bg = std::collections::BTreeSet::new();
    let _ = state.finalize_open_entries_excluding(t7, ToolCallStatus::Failed, &empty_bg);
    state.clear_turn_completed_assistant_id();
    // Next suppressed wakeup appends ChildCompletion and finishes empty without clobbering Turn 3.
    state.append_child_completion(
        "child-101".into(),
        Some("After Error Worker".into()),
        "node-worker-2".into(),
        ChildCompletionStatus::Completed,
        Some("Done.".into()),
        None,
        t8,
        t8,
    );
    state.clear_turn_completed_assistant_id();
    let stale_usage = TokenUsage {
        input_tokens: Some(9),
        output_tokens: Some(0),
        thought_tokens: Some(0),
        cached_read_tokens: Some(0),
        cached_write_tokens: Some(0),
        total_tokens: Some(9),
    };
    let empty_ops = state.apply_turn_result(
        &SessionPromptResult {
            stop_reason: StopReason::EndTurn,
            usage: Some(stale_usage),
            meta: None,
        },
        t8,
        Some(12),
    );
    assert!(
        !empty_ops
            .iter()
            .any(|op| matches!(op, TranscriptDeltaOp::EntryFinalize { .. })),
        "empty wakeup after cleared TurnCompleted must not emit spurious EntryFinalize: {empty_ops:?}"
    );
    let turn3_assistant = state
        .entries
        .iter()
        .rev()
        .find(|e| matches!(e, TranscriptEntry::AssistantMessage { .. }))
        .expect("turn 3 assistant");
    assert!(matches!(
        turn3_assistant,
        TranscriptEntry::AssistantMessage {
            text,
            turn_usage: Some(u),
            turn_duration_ms: Some(777),
            ..
        } if text == "Errored turn partial reply" && u == &turn3_usage
    ));
}

#[test]
fn agy_flat_stream_subagent_tool_calls_never_split_streaming_parent_reply() {
    use crate::acp::TokenUsage;
    use crate::hub::SubagentStatus;
    use crate::providers::agy::normalize_flat_subagent_update;

    let t0 = "2026-12-31T16:12:57Z";
    let t1 = "2026-12-31T16:13:04Z";
    let t2 = "2026-12-31T16:13:05Z";
    let t3 = "2026-12-31T16:13:06Z";
    let mut state = SessionState::new(
        "sess-sub-1",
        None,
        None,
        "/workspace/demo-app",
        "agy",
        "Parallel Tracks",
        t0,
    );

    state.apply_user_prompt(
        "Run Track A and Track B in parallel",
        t0,
        false,
        None,
        None,
        None,
    );

    // Parent begins streaming a markdown summary containing bold and inline code.
    let p1_ops = state.apply_update(
        &ParsedSessionUpdate::AgentMessageChunk {
            text: "2. **Dual-track ".to_string(),
            message_id: Some("step-4".to_string()),
            phase: None,
            subagent_id: None,
        },
        t1,
    );
    assert!(matches!(
        &p1_ops[0],
        TranscriptDeltaOp::EntryAppend {
            entry: TranscriptEntry::AssistantMessage {
                subagent_id: None,
                ..
            }
        }
    ));

    // Subagent B emits an AGY flat-stream `<uuid>:call_...` tool call mid-parent-sentence.
    let sub_b = "4fe9b5d1-123e-4d54-b6f2-df6b3d67e931";
    let sub_a = "d4825119-2b8c-43af-9551-41244b76d9cb";
    let mut tc_b1 = parse_session_update(&serde_json::json!({
        "sessionUpdate": "tool_call",
        "toolCallId": format!("{sub_b}:call_10627175847023531462"),
        "title": "File /workspace/demo-app/AGENTS.md",
        "kind": "read",
        "status": "in_progress"
    }));
    normalize_flat_subagent_update(&mut tc_b1);
    let tc_b1_ops = state.apply_update(&tc_b1, t2);
    assert!(
        !tc_b1_ops
            .iter()
            .any(|op| matches!(op, TranscriptDeltaOp::EntryFinalize { .. })),
        "subagent tool call must NEVER finalize parent streaming reply: {tc_b1_ops:?}"
    );
    assert!(
        tc_b1_ops
            .iter()
            .any(|op| matches!(op, TranscriptDeltaOp::SubagentsReplace { .. })),
        "first subagent tool call must emit SubagentsReplace"
    );

    // Parent streams the middle fragment (`Worktree** (`38`) -> must append to SAME msg!
    let p2_ops = state.apply_update(
        &ParsedSessionUpdate::AgentMessageChunk {
            text: "Worktree** (`38".to_string(),
            message_id: Some("step-4".to_string()),
            phase: None,
            subagent_id: None,
        },
        t2,
    );
    assert!(matches!(
        p2_ops.as_slice(),
        [TranscriptDeltaOp::TextAppend { delta, .. }] if delta == "Worktree** (`38"
    ));

    // Subagent A interleaves a shell tool call right in the middle of the commit SHA.
    let mut tc_a1 = parse_session_update(&serde_json::json!({
        "sessionUpdate": "tool_call",
        "toolCallId": format!("{sub_a}:call_11011873719686764987"),
        "title": "git status -sb",
        "kind": "execute",
        "status": "completed"
    }));
    normalize_flat_subagent_update(&mut tc_a1);
    let tc_a1_ops = state.apply_update(&tc_a1, t2);
    assert!(!tc_a1_ops
        .iter()
        .any(|op| matches!(op, TranscriptDeltaOp::EntryFinalize { .. })));

    // Parent finishes streaming the SHA and closing text.
    let p3_ops = state.apply_update(
        &ParsedSessionUpdate::AgentMessageChunk {
            text: "f345c`) launched cleanly.".to_string(),
            message_id: Some("step-4".to_string()),
            phase: None,
            subagent_id: None,
        },
        t3,
    );
    assert!(matches!(
        p3_ops.as_slice(),
        [TranscriptDeltaOp::TextAppend { delta, .. }] if delta == "f345c`) launched cleanly."
    ));

    // Turn settles with usage: parent reply must be 1 unbroken entry stamped with turn_usage,
    // and both inferred subagents must settle to Completed.
    let turn_usage = TokenUsage {
        input_tokens: Some(1000),
        output_tokens: Some(120),
        total_tokens: Some(1120),
        ..TokenUsage::default()
    };
    let settle_ops = state.apply_turn_result(
        &SessionPromptResult {
            stop_reason: StopReason::EndTurn,
            usage: Some(turn_usage.clone()),
            meta: None,
        },
        t3,
        Some(2400),
    );
    assert!(settle_ops
        .iter()
        .any(|op| matches!(op, TranscriptDeltaOp::SubagentsReplace { .. })));

    let parent_msgs: Vec<&TranscriptEntry> = state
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
        parent_msgs.len(),
        1,
        "parent reply must remain 1 unbroken entry"
    );
    assert!(matches!(
        parent_msgs[0],
        TranscriptEntry::AssistantMessage {
            text,
            is_streaming: false,
            turn_usage: Some(u),
            turn_duration_ms: Some(2400),
            ..
        } if text == "2. **Dual-track Worktree** (`38f345c`) launched cleanly." && u == &turn_usage
    ));

    assert_eq!(state.subagents.len(), 2);
    assert!(state
        .subagents
        .iter()
        .all(|s| s.status == SubagentStatus::Completed && s.entry_count == 1));
}

#[test]
fn standard_acp_subagent_sessions_isolate_thoughts_prose_tools_and_lifecycle() {
    use crate::hub::SubagentStatus;

    let t0 = "2026-12-31T16:20:00Z";
    let t1 = "2026-12-31T16:20:01Z";
    let t2 = "2026-12-31T16:20:02Z";
    let t3 = "2026-12-31T16:20:03Z";
    let mut state = SessionState::new(
        "sess-std-sub",
        None,
        None,
        "/workspace/demo-app",
        "agy",
        "Std Subagents",
        t0,
    );
    state.acp_session_id = Some("acp-parent-1".to_string());
    state.apply_user_prompt("Delegate audit", t0, false, None, None, None);

    // 1. Standard ACP `subagent_update` registers child session without clobbering `updated_at`.
    let sub_upd = parse_session_update(&serde_json::json!({
        "sessionUpdate": "subagent_update",
        "sessionId": "acp-child-1",
        "title": "Security Auditor",
        "description": "Review auth handlers",
        "state": "running",
        "cwd": "/workspace/demo-app"
    }));
    let upd_ops = state.apply_update(&sub_upd, t1);
    assert_eq!(
        state.header.updated_at.as_deref(),
        Some(t0),
        "subagent_update metadata must not bump updated_at"
    );
    assert!(upd_ops
        .iter()
        .any(|op| matches!(op, TranscriptDeltaOp::SubagentsReplace { .. })));

    // 2. Parent starts streaming while child streams thought + message + tool call concurrently.
    state.apply_update(
        &ParsedSessionUpdate::AgentMessageChunk {
            text: "Parent intro. ".to_string(),
            message_id: Some("p-1".to_string()),
            phase: None,
            subagent_id: None,
        },
        t1,
    );

    let mut child_thought = parse_session_update(&serde_json::json!({
        "sessionUpdate": "agent_thought_chunk",
        "content": { "type": "text", "text": "Checking JWT expiry..." }
    }));
    child_thought.attach_child_subagent_id("acp-child-1");
    state.apply_update(&child_thought, t1);

    let mut child_tool = parse_session_update(&serde_json::json!({
        "sessionUpdate": "tool_call",
        "toolCallId": "child-tc-1",
        "title": "Read auth.rs",
        "kind": "read",
        "status": "completed"
    }));
    child_tool.attach_child_subagent_id("acp-child-1");
    let child_tool_ops = state.apply_update(&child_tool, t2);
    // Child tool finalizes child thought, NOT parent AssistantMessage!
    assert!(child_tool_ops.iter().any(|op| matches!(
        op,
        TranscriptDeltaOp::EntryFinalize { entry_id, .. } if entry_id.starts_with("thought_")
    )));
    assert!(!child_tool_ops.iter().any(|op| matches!(
        op,
        TranscriptDeltaOp::EntryFinalize { entry_id, .. } if entry_id.starts_with("msg_")
    )));

    let mut child_msg = parse_session_update(&serde_json::json!({
        "sessionUpdate": "agent_message_chunk",
        "content": { "type": "text", "text": "JWT checks look solid." }
    }));
    child_msg.attach_child_subagent_id("acp-child-1");
    state.apply_update(&child_msg, t2);

    // 3. Parent resumes streaming -> still appends to parent `msg_` entry!
    let parent_cont = state.apply_update(
        &ParsedSessionUpdate::AgentMessageChunk {
            text: "Parent outro.".to_string(),
            message_id: Some("p-1".to_string()),
            phase: None,
            subagent_id: None,
        },
        t2,
    );
    assert!(matches!(
        parent_cont.as_slice(),
        [TranscriptDeltaOp::TextAppend { delta, .. }] if delta == "Parent outro."
    ));

    // 4. Parent ToolCall with `ToolCallContent::Session` links `parent_tool_call_id`.
    let parent_spawn = parse_session_update(&serde_json::json!({
        "sessionUpdate": "tool_call",
        "toolCallId": "parent-spawn-1",
        "title": "Spawn Security Auditor",
        "kind": "other",
        "status": "completed",
        "content": [{ "type": "session", "sessionId": "acp-child-1" }]
    }));
    state.apply_update(&parent_spawn, t2);

    // 5. Explicit `subagent_update` transitions child to `idle`, preserved across parent `EndTurn`.
    let child_idle = parse_session_update(&serde_json::json!({
        "sessionUpdate": "subagent_update",
        "sessionId": "acp-child-1",
        "state": "idle"
    }));
    state.apply_update(&child_idle, t3);
    state.apply_turn_result(
        &SessionPromptResult {
            stop_reason: StopReason::EndTurn,
            usage: None,
            meta: None,
        },
        t3,
        Some(1000),
    );

    let sub = state
        .subagents
        .iter()
        .find(|s| s.id == "acp-child-1")
        .expect("child subagent record");
    assert_eq!(sub.title.as_deref(), Some("Security Auditor"));
    assert_eq!(sub.description.as_deref(), Some("Review auth handlers"));
    assert_eq!(sub.cwd.as_deref(), Some("/workspace/demo-app"));
    assert_eq!(sub.parent_tool_call_id.as_deref(), Some("parent-spawn-1"));
    assert_eq!(sub.status, SubagentStatus::Idle);
    assert_eq!(sub.entry_count, 3);

    let parent_reply = state
        .entries
        .iter()
        .find(|e| {
            matches!(
                e,
                TranscriptEntry::AssistantMessage {
                    subagent_id: None,
                    ..
                }
            )
        })
        .expect("parent reply");
    assert!(matches!(
        parent_reply,
        TranscriptEntry::AssistantMessage { text, .. } if text == "Parent intro. Parent outro."
    ));
}

#[test]
fn subagent_regression_guards_tool_id_collisions_running_survival_and_mainline_reset() {
    use crate::hub::SubagentStatus;

    let t0 = "2026-12-31T16:40:00Z";
    let t1 = "2026-12-31T16:40:01Z";
    let t2 = "2026-12-31T16:40:02Z";
    let mut state = SessionState::new(
        "sess-guard",
        None,
        None,
        "/workspace/demo-app",
        "agy",
        "Guards",
        t0,
    );
    state.apply_user_prompt("Anchor turn", t0, false, None, None, None);
    let anchor_id = entry_id_of(&state.entries[0]).to_string();

    // P0-2: Parent and two sibling subagents all emit `toolCallId = "call_1"` without colliding.
    state.apply_update(
        &ParsedSessionUpdate::ToolCall {
            tool_call_id: "call_1".into(),
            title: "Parent tool".into(),
            kind: Some("read".into()),
            status: ToolCallStatus::InProgress,
            locations: vec![],
            content: vec![],
            raw_input: None,
            raw_output: None,
            is_background_meta: false,
            subagent_id: None,
        },
        t1,
    );
    state.apply_update(
        &ParsedSessionUpdate::SubagentUpdate {
            session_id: "child-explicit".into(),
            title: Some("Explicit Child".into()),
            description: None,
            state: Some("running".into()),
            cwd: None,
        },
        t1,
    );
    state.apply_update(
        &ParsedSessionUpdate::ToolCall {
            tool_call_id: "call_1".into(),
            title: "Explicit child tool".into(),
            kind: Some("read".into()),
            status: ToolCallStatus::InProgress,
            locations: vec![],
            content: vec![],
            raw_input: None,
            raw_output: None,
            is_background_meta: true,
            subagent_id: Some("child-explicit".into()),
        },
        t1,
    );
    state.apply_update(
        &ParsedSessionUpdate::AgentMessageChunk {
            text: "Explicit child streaming ".into(),
            message_id: None,
            phase: None,
            subagent_id: Some("child-explicit".into()),
        },
        t1,
    );
    state.apply_update(
        &ParsedSessionUpdate::ToolCall {
            tool_call_id: "call_1".into(),
            title: "Inferred AGY child tool".into(),
            kind: Some("read".into()),
            status: ToolCallStatus::InProgress,
            locations: vec![],
            content: vec![],
            raw_input: None,
            raw_output: None,
            is_background_meta: true,
            subagent_id: Some("child-inferred".into()),
        },
        t1,
    );

    let tool_entries: Vec<&TranscriptEntry> = state
        .entries
        .iter()
        .filter(|e| matches!(e, TranscriptEntry::ToolCall { .. }))
        .collect();
    assert_eq!(
        tool_entries.len(),
        3,
        "parent and subagents sharing call_1 must not overwrite each other"
    );

    // P0-3A & P0-3B: On parent EndTurn, explicit Running child stays streaming/InProgress,
    // while inferred child settles BOTH SubagentRecord and its InProgress ToolCall!
    state.apply_turn_result(
        &SessionPromptResult {
            stop_reason: StopReason::EndTurn,
            usage: None,
            meta: None,
        },
        t2,
        Some(500),
    );
    assert!(matches!(
        state.entries.iter().find(|e| matches!(
            e,
            TranscriptEntry::AssistantMessage { subagent_id: Some(s), .. } if s == "child-explicit"
        )),
        Some(TranscriptEntry::AssistantMessage {
            is_streaming: true,
            ..
        })
    ));
    assert!(matches!(
        state.entries.iter().find(|e| matches!(
            e,
            TranscriptEntry::ToolCall { subagent_id: Some(s), .. } if s == "child-explicit"
        )),
        Some(TranscriptEntry::ToolCall {
            status: ToolCallStatus::InProgress,
            ..
        })
    ));
    assert!(matches!(
        state.entries.iter().find(|e| matches!(
            e,
            TranscriptEntry::ToolCall { subagent_id: Some(s), .. } if s == "child-inferred"
        )),
        Some(TranscriptEntry::ToolCall {
            status: ToolCallStatus::Completed,
            ..
        })
    ));

    // P1-1: Subagent entry cannot be chosen as mainline reset anchor, and reset/undo reconcile `entry_count`.
    let sub_entry_id = entry_id_of(
        state
            .entries
            .iter()
            .find(|e| entry_subagent_id(e).is_some())
            .unwrap(),
    )
    .to_string();
    assert!(state.try_reset_mainline(&sub_entry_id, false, t2).is_err());

    let reset = state
        .try_reset_mainline(&anchor_id, false, t2)
        .expect("reset");
    assert!(!reset.no_op);
    assert!(state.subagents.iter().all(|s| s.entry_count == 0));

    let _ = state.undo_mainline_reset(t2).expect("undo");
    assert_eq!(
        state
            .subagents
            .iter()
            .find(|s| s.id == "child-explicit")
            .unwrap()
            .entry_count,
        2
    );
    assert_eq!(
        state
            .subagents
            .iter()
            .find(|s| s.id == "child-inferred")
            .unwrap()
            .entry_count,
        1
    );

    // P0-3C: Teardown `finalize_all_open_entries` settles still-running explicit subagents cleanly.
    let teardown_ops = state.finalize_all_open_entries(t2, ToolCallStatus::Failed);
    assert!(teardown_ops
        .iter()
        .any(|op| matches!(op, TranscriptDeltaOp::SubagentsReplace { .. })));
    assert_eq!(
        state
            .subagents
            .iter()
            .find(|s| s.id == "child-explicit")
            .unwrap()
            .status,
        SubagentStatus::Failed
    );
}

#[test]
fn inferred_agy_subagent_metadata_stamps_role_without_breaking_turn_settlement() {
    use crate::hub::SubagentStatus;
    use crate::providers::agy::{normalize_flat_subagent_update, AgySubagentCorrelator};

    let t0 = "2027-01-01T03:00:00Z";
    let t1 = "2027-01-01T03:00:01Z";
    let t2 = "2027-01-01T03:00:02Z";
    let mut state = SessionState::new(
        "sess-agy-meta",
        None,
        None,
        "/workspace/demo-app",
        "agy",
        "AGY Meta",
        t0,
    );
    state.apply_user_prompt("Audit PLG-23", t0, false, None, None, None);

    let mut corr = AgySubagentCorrelator::new();
    let mut parent_tc = parse_session_update(&serde_json::json!({
        "sessionUpdate": "tool_call",
        "toolCallId": "call_parent_spawn",
        "name": "invoke_subagent",
        "title": "Run invoke_subagent",
        "kind": "other",
        "status": "in_progress",
        "rawInput": {
            "Role": "PLG-23 Client Auditor",
            "TypeName": "research",
            "Prompt": "Verify Desktop subagent contract"
        }
    }));
    normalize_flat_subagent_update(&mut parent_tc);
    assert!(corr.correlate_update(&parent_tc).is_none());
    state.apply_update(&parent_tc, t1);

    let mut child_tc = parse_session_update(&serde_json::json!({
        "sessionUpdate": "tool_call",
        "toolCallId": "449a4fe6-841f-4972-971b-66ec155dee50:call_1",
        "title": "git log -n 5 --oneline",
        "kind": "execute",
        "status": "completed"
    }));
    normalize_flat_subagent_update(&mut child_tc);
    let meta = corr
        .correlate_update(&child_tc)
        .expect("single pending invoke_subagent must bind to child UUID");
    state.apply_update(&child_tc, t1);
    let updated_before_meta = state.header.updated_at.clone();
    let meta_op = state.apply_inferred_subagent_metadata(
        &meta.subagent_id,
        meta.title.as_deref(),
        meta.description.as_deref(),
        meta.parent_tool_call_id.as_deref(),
        t2,
    );
    assert!(matches!(
        meta_op,
        Some(TranscriptDeltaOp::SubagentsReplace { .. })
    ));
    assert_eq!(
        state.header.updated_at, updated_before_meta,
        "inferred metadata must never bump header.updated_at"
    );

    // Must still settle on parent EndTurn because AGY subagents are inferred, not explicit.
    state.apply_turn_result(
        &SessionPromptResult {
            stop_reason: StopReason::EndTurn,
            usage: None,
            meta: None,
        },
        t2,
        Some(500),
    );
    let rec = state
        .subagents
        .iter()
        .find(|s| s.id == "449a4fe6-841f-4972-971b-66ec155dee50")
        .expect("subagent record");
    assert_eq!(rec.title.as_deref(), Some("PLG-23 Client Auditor"));
    assert_eq!(
        rec.description.as_deref(),
        Some("research · Verify Desktop subagent contract")
    );
    assert_eq!(
        rec.parent_tool_call_id.as_deref(),
        Some("call_parent_spawn")
    );
    assert_eq!(rec.status, SubagentStatus::Completed);
    assert_eq!(rec.entry_count, 1);
}
