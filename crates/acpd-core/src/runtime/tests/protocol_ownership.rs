//! Deterministic regression tests for wire timestamp ownership (`updated_at`) and
//! deterministic `node.inventory` / `node.register` / `session.list` session ordering.

use super::*;
use crate::acp::ParsedSessionUpdate;
use crate::reducer::SessionState;

#[tokio::test]
async fn session_update_control_plane_fields_preserve_updated_at_verbatim() {
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-ownership".to_string(),
            node_name: "Ownership Node".to_string(),
            node_kind: NodeKind::AcpdDaemon,
            providers_dir: None,
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 8,
            ..EngineConfig::default()
        },
        Arc::new(MockAcpFactory),
    )
    .await
    .expect("engine");

    let mut rx = engine.subscribe_events();
    let historical_created = "2026-12-20T09:15:00Z";
    let historical_updated = "2026-12-23T07:02:05Z";

    // 1. Hydrate a session with explicit historical timestamps.
    engine
        .handle_envelope(Envelope::new(
            "req-hydrate",
            "session.hydrate",
            now_rfc3339(),
            json!({
                "sessionId": "sess-hist-1",
                "agentId": "agy",
                "workspacePath": "/workspace/demo",
                "title": "Historical Thread",
                "createdAt": historical_created,
                "updatedAt": historical_updated
            }),
        ))
        .await;

    let hydrate_ack = next_matching(&mut rx, |ev| {
        ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("req-hydrate")
    })
    .await;
    assert_eq!(
        hydrate_ack.payload["session"]["updatedAt"].as_str(),
        Some(historical_updated)
    );

    // 2. Apply background control-plane `session.update` mutations (`compactionPolicy`,
    // `hookSubscriptions`, `pinned`, `title`, `bypassPermissions`, `envOverrides`,
    // `mcpServers`, `systemPrompt`) and verify `header.updated_at` stays untouched.
    engine
        .handle_envelope(Envelope::new(
            "req-update-1",
            "session.update",
            now_rfc3339(),
            json!({
                "sessionId": "sess-hist-1",
                "title": "Renamed Historical Thread",
                "pinned": true,
                "bypassPermissions": true,
                "compactionPolicy": {
                    "postTurnAutoCompact": true,
                    "budgetPercent": 65,
                    "forwardNativeEnv": true
                },
                "hookSubscriptions": [
                    { "event": "before_prompt", "timeoutMs": 1500, "failurePolicy": "fail_open" }
                ],
                "envOverrides": { "DEMO_FLAG": "1" },
                "mcpServers": [{ "name": "demo", "url": "http://127.0.0.1:9000/mcp" }],
                "systemPrompt": "Be concise."
            }),
        ))
        .await;

    let update_ack = next_matching(&mut rx, |ev| {
        ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("req-update-1")
    })
    .await;
    assert_eq!(
        update_ack.payload["session"]["title"].as_str(),
        Some("Renamed Historical Thread")
    );
    assert_eq!(
        update_ack.payload["session"]["pinned"].as_bool(),
        Some(true)
    );
    assert_eq!(
        update_ack.payload["session"]["updatedAt"].as_str(),
        Some(historical_updated),
        "control-plane session.update must never overwrite header.updated_at"
    );

    // 3. Idle disconnect (`evict: false`) and config set must also preserve `updated_at`.
    engine
        .handle_envelope(Envelope::new(
            "req-config-set",
            "session.config.set",
            now_rfc3339(),
            json!({
                "sessionId": "sess-hist-1",
                "configId": "model",
                "value": "gemini-4-neon"
            }),
        ))
        .await;
    let cfg_ack = next_matching(&mut rx, |ev| {
        ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("req-config-set")
    })
    .await;
    assert_eq!(
        cfg_ack.payload["session"]["updatedAt"].as_str(),
        Some(historical_updated)
    );

    engine
        .handle_envelope(Envelope::new(
            "req-idle-disconnect",
            "session.disconnect",
            now_rfc3339(),
            json!({
                "sessionId": "sess-hist-1",
                "evict": false
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |ev| {
        ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("req-idle-disconnect")
    })
    .await;

    let inv = engine.build_node_inventory_envelope().await;
    assert_eq!(
        inv.payload["sessions"][0]["updatedAt"].as_str(),
        Some(historical_updated),
        "inventory header must still preserve historical updated_at after control-plane updates and idle disconnect"
    );
}

#[tokio::test]
async fn node_inventory_and_session_list_sort_deterministically_by_updated_at_desc_id_asc() {
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-order".to_string(),
            node_name: "Order Node".to_string(),
            node_kind: NodeKind::AcpdDaemon,
            providers_dir: None,
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 8,
            ..EngineConfig::default()
        },
        Arc::new(MockAcpFactory),
    )
    .await
    .expect("engine");

    // Hydrate multiple sessions in intentionally scrambled timestamp and ID order,
    // including ties (both identical string and equivalent RFC 3339 fractional zero).
    let fixtures = [
        ("sess-b", "2026-12-23T07:02:05Z"),
        ("sess-oldest", "2026-12-20T01:00:00Z"),
        ("sess-newest", "2026-12-26T23:59:59Z"),
        ("sess-a", "2026-12-23T07:02:05.000Z"),
        ("sess-c", "2026-12-23T07:02:05Z"),
        ("sess-mid", "2026-12-24T12:30:00Z"),
    ];

    for (idx, (sid, updated_at)) in fixtures.iter().enumerate() {
        engine
            .handle_envelope(Envelope::new(
                format!("req-hyd-{idx}"),
                "session.hydrate",
                now_rfc3339(),
                json!({
                    "sessionId": sid,
                    "agentId": "agy",
                    "workspacePath": "/workspace/demo",
                    "title": sid,
                    "createdAt": "2026-12-19T00:00:00Z",
                    "updatedAt": updated_at
                }),
            ))
            .await;
    }

    let expected = vec![
        "sess-newest",
        "sess-mid",
        "sess-a",
        "sess-b",
        "sess-c",
        "sess-oldest",
    ];

    let inv = engine.build_node_inventory_envelope().await;
    let inv_ids: Vec<&str> = inv.payload["sessions"]
        .as_array()
        .expect("inventory sessions array")
        .iter()
        .map(|s| s["id"].as_str().expect("session id"))
        .collect();
    assert_eq!(inv_ids, expected);

    let reg = engine.build_node_register_envelope().await;
    let reg_ids: Vec<&str> = reg.payload["sessions"]
        .as_array()
        .expect("register sessions array")
        .iter()
        .map(|s| s["id"].as_str().expect("session id"))
        .collect();
    assert_eq!(reg_ids, expected);

    let mut rx = engine.subscribe_events();
    engine
        .handle_envelope(Envelope::new(
            "req-list",
            "session.list",
            now_rfc3339(),
            json!({}),
        ))
        .await;
    let list_res = next_matching(&mut rx, |ev| {
        ev.message_type == "session.list.result" && ev.correlation_id.as_deref() == Some("req-list")
    })
    .await;
    let list_ids: Vec<&str> = list_res.payload["sessions"]
        .as_array()
        .expect("session.list.result sessions array")
        .iter()
        .map(|s| s["id"].as_str().expect("session id"))
        .collect();
    assert_eq!(list_ids, expected);
}

#[tokio::test]
async fn conversational_content_activity_advances_updated_at_normally() {
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-content".to_string(),
            node_name: "Content Node".to_string(),
            node_kind: NodeKind::AcpdDaemon,
            providers_dir: None,
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 8,
            ..EngineConfig::default()
        },
        Arc::new(MockAcpFactory),
    )
    .await
    .expect("engine");

    let mut rx = engine.subscribe_events();
    let historical_updated = "2026-12-23T07:02:05Z";

    // Case A: `session.entry.append` advances `updated_at` past the hydrated timestamp.
    engine
        .handle_envelope(Envelope::new(
            "req-hyd-a",
            "session.hydrate",
            now_rfc3339(),
            json!({
                "sessionId": "sess-append-1",
                "agentId": "agy",
                "workspacePath": "/workspace/demo",
                "title": "Append Test",
                "createdAt": "2026-12-20T00:00:00Z",
                "updatedAt": historical_updated
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |ev| {
        ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("req-hyd-a")
    })
    .await;

    engine
        .handle_envelope(Envelope::new(
            "req-append",
            "session.entry.append",
            now_rfc3339(),
            json!({
                "sessionId": "sess-append-1",
                "entry": {
                    "type": "assistant_message",
                    "id": "msg-ext-1",
                    "timestamp": "2026-12-27T18:00:00Z",
                    "text": "Appended assistant note",
                    "isStreaming": false
                }
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |ev| {
        ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("req-append")
    })
    .await;

    let inv = engine.build_node_inventory_envelope().await;
    let after_append = inv.payload["sessions"][0]["updatedAt"]
        .as_str()
        .expect("updatedAt present");
    assert_ne!(
        after_append, historical_updated,
        "session.entry.append must advance header.updated_at"
    );

    // Case B: live `prompt.send` turn advances `updated_at` past the hydrated timestamp.
    engine
        .handle_envelope(Envelope::new(
            "req-hyd-b",
            "session.hydrate",
            now_rfc3339(),
            json!({
                "sessionId": "sess-turn-1",
                "agentId": "agy",
                "workspacePath": "/workspace/demo",
                "title": "Turn Test",
                "bypassPermissions": true,
                "createdAt": "2026-12-20T00:00:00Z",
                "updatedAt": historical_updated
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |ev| {
        ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("req-hyd-b")
    })
    .await;

    engine
        .handle_envelope(Envelope::new(
            "req-prompt-turn",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": "sess-turn-1",
                "prompt": "Hello live turn"
            }),
        ))
        .await;

    let _ = next_matching(&mut rx, |ev| {
        ev.message_type == "session.delta"
            && ev.payload["sessionId"] == "sess-turn-1"
            && ev.payload["ops"].as_array().is_some_and(|ops| {
                ops.iter()
                    .any(|o| o["op"] == "status_update" && o["activityState"] == "done")
            })
    })
    .await;

    let inv2 = engine.build_node_inventory_envelope().await;
    let turn_header = inv2.payload["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["id"] == "sess-turn-1")
        .expect("sess-turn-1 in inventory");
    assert_ne!(
        turn_header["updatedAt"].as_str(),
        Some(historical_updated),
        "live prompt turn must advance header.updated_at"
    );
}

#[test]
fn reducer_apply_update_only_advances_updated_at_for_conversational_content() {
    let mut state = SessionState::new(
        "sess-reducer-1",
        None,
        None,
        "/workspace/demo",
        "agy",
        "Reducer Ownership",
        "2026-12-23T07:02:05Z",
    );

    // Control-plane ACP updates must preserve `updated_at`.
    let _ = state.apply_update(
        &ParsedSessionUpdate::AvailableCommandsUpdate {
            commands: Vec::new(),
        },
        "2026-12-27T10:00:00Z",
    );
    let _ = state.apply_update(
        &ParsedSessionUpdate::ConfigOptionUpdate {
            config_options: Vec::new(),
        },
        "2026-12-27T10:01:00Z",
    );
    let _ = state.apply_update(
        &ParsedSessionUpdate::CurrentModeUpdate {
            current_mode_id: "default".to_string(),
        },
        "2026-12-27T10:02:00Z",
    );
    let _ = state.apply_update(
        &ParsedSessionUpdate::UsageUpdate {
            used: 100,
            size: 1000,
            cost_amount: None,
            cost_currency: None,
            effective_limit: None,
            turn_usage: None,
        },
        "2026-12-27T10:03:00Z",
    );
    let _ = state.apply_update(
        &ParsedSessionUpdate::SessionInfoUpdate {
            title: Some("Auto Title".to_string()),
            thread_status: None,
            goal: None,
        },
        "2026-12-27T10:04:00Z",
    );
    assert_eq!(
        state.header.updated_at.as_deref(),
        Some("2026-12-23T07:02:05Z"),
        "control-plane ACP updates must preserve header.updated_at"
    );

    // Streaming assistant content MUST advance `updated_at`.
    let _ = state.apply_update(
        &ParsedSessionUpdate::AgentMessageChunk {
            text: "Hello!".to_string(),
            message_id: Some("m1".to_string()),
            phase: None,
            subagent_id: None,
        },
        "2026-12-27T10:05:00Z",
    );
    assert_eq!(
        state.header.updated_at.as_deref(),
        Some("2026-12-27T10:05:00Z")
    );
}

#[tokio::test]
async fn node_inventory_distinguishes_omitted_agents_from_explicit_empty_agents() {
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-inv-agents".to_string(),
            node_name: "Inventory Agents Node".to_string(),
            node_kind: NodeKind::AcpdDaemon,
            providers_dir: None,
            manifests: vec![fake_manifest("agy")],
            coalesce_window_ms: 8,
            ..EngineConfig::default()
        },
        Arc::new(MockAcpFactory),
    )
    .await
    .expect("engine");

    let mut rx = engine.subscribe_events();

    // 1. Full inventory includes current agents.
    let full_initial = engine.build_node_inventory_envelope().await;
    let full_initial_obj = full_initial
        .payload
        .as_object()
        .expect("full inventory payload object");
    assert_eq!(
        full_initial_obj
            .get("agents")
            .and_then(Value::as_array)
            .map(Vec::len),
        Some(1),
        "full inventory must include configured agents"
    );

    // 2. Incremental inventory with `agents_dirty == false` MUST omit the `"agents"` key.
    engine
        .handle_envelope(Envelope::new(
            "req-proj-add-1",
            "projects.add",
            now_rfc3339(),
            json!({
                "rootPath": "/workspace/demo-a",
                "name": "Demo A"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |ev| {
        ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("req-proj-add-1")
    })
    .await;
    let inc_unchanged = next_matching(&mut rx, |ev| ev.message_type == "node.inventory").await;
    let inc_unchanged_obj = inc_unchanged
        .payload
        .as_object()
        .expect("incremental inventory payload object");
    assert!(
        !inc_unchanged_obj.contains_key("agents"),
        "incremental node.inventory with agents_dirty == false must omit \"agents\", got: {}",
        inc_unchanged.payload
    );

    // 3. Removing the LAST provider (`agents_dirty == true`, remaining = 0) MUST emit explicit `"agents": []`.
    engine
        .handle_envelope(Envelope::new(
            "req-provider-remove-last",
            "providers.remove",
            now_rfc3339(),
            json!({
                "providerId": "agy"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |ev| {
        ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("req-provider-remove-last")
    })
    .await;
    let inc_removed_last = next_matching(&mut rx, |ev| ev.message_type == "node.inventory").await;
    let inc_removed_last_obj = inc_removed_last
        .payload
        .as_object()
        .expect("post-remove inventory payload object");
    assert_eq!(
        inc_removed_last_obj.get("agents"),
        Some(&json!([])),
        "removing the last provider must emit explicit \"agents\": [], got: {}",
        inc_removed_last.payload
    );

    // 4. Subsequent incremental inventory (`agents_dirty == false` again) MUST omit `"agents"`.
    engine
        .handle_envelope(Envelope::new(
            "req-proj-add-2",
            "projects.add",
            now_rfc3339(),
            json!({
                "rootPath": "/workspace/demo-b",
                "name": "Demo B"
            }),
        ))
        .await;
    let _ = next_matching(&mut rx, |ev| {
        ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("req-proj-add-2")
    })
    .await;
    let inc_after_remove = next_matching(&mut rx, |ev| ev.message_type == "node.inventory").await;
    let inc_after_remove_obj = inc_after_remove
        .payload
        .as_object()
        .expect("subsequent incremental inventory payload object");
    assert!(
        !inc_after_remove_obj.contains_key("agents"),
        "subsequent incremental inventory with agents_dirty == false must omit \"agents\", got: {}",
        inc_after_remove.payload
    );

    // 5. Full `build_node_inventory_envelope()` with 0 providers MUST emit explicit `"agents": []`.
    let full_empty = engine.build_node_inventory_envelope().await;
    let full_empty_obj = full_empty
        .payload
        .as_object()
        .expect("full empty inventory payload object");
    assert_eq!(
        full_empty_obj.get("agents"),
        Some(&json!([])),
        "full node.inventory with no providers must include explicit \"agents\": [], got: {}",
        full_empty.payload
    );
}
