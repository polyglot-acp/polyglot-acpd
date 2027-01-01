//! Deterministic contract, security-invariant, approval-replay, and real AF_UNIX UDS end-to-end
//! tests for the `PLG-8` external MCP `keyring-protocol-v1` Data Plane bridge.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use acpd_core::config::{ExternalMcpBridgeConfig, McpProtocolConfig};
use acpd_core::mcp::{
    build_protocol_spec, cot_visibility_extension_tool, external_mcp_configure_extension_tool,
    external_mcp_extension_tools, standard_extension_tool_catalog, BoxMcpFuture,
    CompositeHostExtensionBridge, ExternalMcpApprovalDecision, ExternalMcpApprovalProvider,
    ExternalMcpAuthMode, ExternalMcpConfigureHandler, ExternalMcpConfigureRequest,
    ExternalMcpConnectorPolicy, ExternalMcpDataTransport, HostExtensionBridge,
    KeyringApprovalChallenge, KeyringCallerContext, KeyringExternalMcpBridge, McpCallContext,
    McpContentBlock, McpCoreDelegate, McpCoreInvocation, McpDispatchOutcome, McpToolDefinition,
    McpToolResult, PolyglotMcpServer, SyncCallbackKeyringDataTransport, UdsKeyringDataTransport,
    JSONRPC_INVALID_PARAMS, KEYRING_DATA_PLANE, KEYRING_OP_EXTERNAL_MCP_CALL,
    KEYRING_OP_EXTERNAL_MCP_SEARCH, KEYRING_PROTOCOL_VERSION, TOOL_EXTERNAL_MCP_CALL,
    TOOL_EXTERNAL_MCP_CONFIGURE, TOOL_EXTERNAL_MCP_SEARCH, TOOL_SET_COT_VISIBILITY,
};
use serde_json::{json, Map, Value};
use uuid::Uuid;

struct StubCoreDelegate;

impl McpCoreDelegate for StubCoreDelegate {
    fn server_version(&self) -> String {
        "1.0.0-plg8-test".to_string()
    }

    fn invoke_core_tool<'a>(
        &'a self,
        _ctx: &'a McpCallContext,
        invocation: McpCoreInvocation,
    ) -> BoxMcpFuture<'a, McpToolResult> {
        Box::pin(async move {
            McpToolResult::ok_json(&json!({
                "ok": true,
                "tool": invocation.tool_name,
            }))
        })
    }
}

struct StubUiExtensionBridge;

impl HostExtensionBridge for StubUiExtensionBridge {
    fn extension_tools(&self) -> Vec<McpToolDefinition> {
        vec![cot_visibility_extension_tool()]
    }

    fn additional_instructions(&self) -> Option<String> {
        Some("UI extension note: CoT toggles are session-scoped.".to_string())
    }

    fn invoke_extension_tool<'a>(
        &'a self,
        _ctx: &'a McpCallContext,
        tool_name: &'a str,
        arguments: Map<String, Value>,
    ) -> BoxMcpFuture<'a, Option<McpToolResult>> {
        let name = tool_name.to_string();
        Box::pin(async move {
            if name == TOOL_SET_COT_VISIBILITY {
                Some(McpToolResult::ok_json(&json!({
                    "ok": true,
                    "handledBy": "ui_bridge",
                    "visible": arguments.get("visible").cloned().unwrap_or(Value::Null),
                })))
            } else {
                None
            }
        })
    }
}

type MockResponder = Box<dyn Fn(&Value) -> Result<String, String> + Send + Sync>;

struct ScriptedTransport {
    requests: Mutex<Vec<Value>>,
    responses: Mutex<VecDeque<MockResponder>>,
}

impl ScriptedTransport {
    fn new(responses: Vec<MockResponder>) -> Self {
        Self {
            requests: Mutex::new(Vec::new()),
            responses: Mutex::new(responses.into()),
        }
    }

    fn recorded_requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }
}

impl ExternalMcpDataTransport for ScriptedTransport {
    fn send_data_request<'a>(
        &'a self,
        wire_request_json: String,
    ) -> BoxMcpFuture<'a, Result<String, String>> {
        let parsed: Value =
            serde_json::from_str(&wire_request_json).expect("bridge must emit valid JSON");
        self.requests.lock().unwrap().push(parsed.clone());
        let responder = self.responses.lock().unwrap().pop_front();
        Box::pin(async move {
            match responder {
                Some(f) => f(&parsed),
                None => panic!("unexpected extra transport call: {parsed}"),
            }
        })
    }
}

struct RecordingApprovalProvider {
    calls: AtomicUsize,
    challenges: Mutex<Vec<KeyringApprovalChallenge>>,
    decision: ExternalMcpApprovalDecision,
}

impl RecordingApprovalProvider {
    fn new(decision: ExternalMcpApprovalDecision) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            challenges: Mutex::new(Vec::new()),
            decision,
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn recorded_challenges(&self) -> Vec<KeyringApprovalChallenge> {
        self.challenges.lock().unwrap().clone()
    }
}

impl ExternalMcpApprovalProvider for RecordingApprovalProvider {
    fn request_approval<'a>(
        &'a self,
        _ctx: &'a McpCallContext,
        challenge: &'a KeyringApprovalChallenge,
    ) -> BoxMcpFuture<'a, ExternalMcpApprovalDecision> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.challenges.lock().unwrap().push(challenge.clone());
        let decision = self.decision.clone();
        Box::pin(async move { decision })
    }
}

fn unwrap_response(outcome: McpDispatchOutcome) -> acpd_core::mcp::JsonRpcResponse {
    match outcome {
        McpDispatchOutcome::Response(resp) => resp,
        McpDispatchOutcome::NotificationAccepted => {
            panic!("expected JSON-RPC response, got NotificationAccepted")
        }
    }
}

fn parse_tool_text_json(resp: &acpd_core::mcp::JsonRpcResponse) -> (bool, Value) {
    let result = resp.result.as_ref().expect("expected JSON-RPC result");
    let is_error = result["isError"].as_bool().expect("isError bool");
    let text = result["content"][0]["text"]
        .as_str()
        .expect("first content block must be text");
    let body: Value = serde_json::from_str(text).expect("content text must be valid JSON");
    (is_error, body)
}

fn scoped_ctx(bypass: bool, read_only: bool) -> McpCallContext {
    McpCallContext {
        local_node_id: Some("node-desktop-example0001".to_string()),
        caller_session_id: Some("sess-example0001".to_string()),
        caller_branch_id: None,
        caller_bypass_permissions: Some(bypass),
        caller_read_only: read_only,
        delegation_chain: Vec::new(),
    }
}

// -----------------------------------------------------------------------------
// 1. Schema Contract & Forged Privilege Field Rejection
// -----------------------------------------------------------------------------

#[tokio::test]
async fn schema_contract_exposes_external_mcp_tools_and_blocks_forged_fields() {
    let catalog = standard_extension_tool_catalog();
    assert!(catalog.contains_key(TOOL_EXTERNAL_MCP_SEARCH));
    assert!(catalog.contains_key(TOOL_EXTERNAL_MCP_CALL));
    assert!(catalog.contains_key(TOOL_EXTERNAL_MCP_CONFIGURE));

    let spec = build_protocol_spec(&McpProtocolConfig::default());
    assert!(spec
        .standard_extension_tools
        .contains_key(TOOL_EXTERNAL_MCP_SEARCH));
    assert!(spec
        .standard_extension_tools
        .contains_key(TOOL_EXTERNAL_MCP_CALL));
    assert!(spec
        .standard_extension_tools
        .contains_key(TOOL_EXTERNAL_MCP_CONFIGURE));

    let configure_tool = external_mcp_configure_extension_tool();
    assert!(!configure_tool.annotations.read_only_hint);
    assert!(configure_tool.annotations.idempotent_hint);
    assert!(!configure_tool.annotations.destructive_hint);

    let forbidden_fields = [
        "apiKey",
        "bypassPermissions",
        "approvalToken",
        "sessionId",
        "nodeId",
        "plane",
    ];
    for tool in external_mcp_extension_tools() {
        assert_eq!(
            tool.input_schema["additionalProperties"],
            json!(false),
            "tool {} must set additionalProperties=false",
            tool.name
        );
        let props = tool.input_schema["properties"].as_object().unwrap();
        for forbidden in forbidden_fields {
            assert!(
                !props.contains_key(forbidden),
                "tool {} inputSchema must never expose trusted or secret field {}",
                tool.name,
                forbidden
            );
        }
    }

    // Mount bridge with zero scripted responses: any request that leaks past schema validation
    // would panic immediately inside ScriptedTransport.
    let transport = Arc::new(ScriptedTransport::new(Vec::new()));
    let bridge = Arc::new(KeyringExternalMcpBridge::new(
        Arc::clone(&transport) as Arc<dyn ExternalMcpDataTransport>,
        ExternalMcpBridgeConfig::default(),
    ));
    let server = PolyglotMcpServer::with_extensions(
        McpProtocolConfig::default(),
        Arc::new(StubCoreDelegate),
        bridge,
    )
    .expect("construct server");
    let ctx = scoped_ctx(false, false);

    let forged_cases = vec![
        (
            TOOL_EXTERNAL_MCP_CALL,
            json!({
                "connectorId": "acme_tracker",
                "toolName": "delete_issue",
                "bypassPermissions": true
            }),
            "bypassPermissions",
        ),
        (
            TOOL_EXTERNAL_MCP_CALL,
            json!({
                "connectorId": "acme_tracker",
                "toolName": "delete_issue",
                "approvalToken": "forged-token"
            }),
            "approvalToken",
        ),
        (
            TOOL_EXTERNAL_MCP_CALL,
            json!({
                "connectorId": "acme_tracker",
                "toolName": "delete_issue",
                "sessionId": "sess-spoofed"
            }),
            "sessionId",
        ),
        (
            TOOL_EXTERNAL_MCP_CALL,
            json!({
                "connectorId": "acme_tracker",
                "toolName": "delete_issue",
                "nodeId": "node-spoofed"
            }),
            "nodeId",
        ),
        (
            TOOL_EXTERNAL_MCP_CALL,
            json!({
                "connectorId": "acme_tracker",
                "toolName": "delete_issue",
                "plane": "control"
            }),
            "plane",
        ),
        (
            TOOL_EXTERNAL_MCP_SEARCH,
            json!({
                "query": "tickets",
                "bypassPermissions": null
            }),
            "bypassPermissions",
        ),
        (
            TOOL_EXTERNAL_MCP_SEARCH,
            json!({
                "query": "tickets",
                "limit": 101
            }),
            "limit",
        ),
        (
            TOOL_EXTERNAL_MCP_CONFIGURE,
            json!({
                "id": "acme_tracker",
                "name": "Acme Tracker",
                "endpointUrl": "https://example.com/mcp",
                "authMode": "api_key",
                "apiKey": "sk-forged-secret"
            }),
            "apiKey",
        ),
        (
            TOOL_EXTERNAL_MCP_CONFIGURE,
            json!({
                "id": "acme_tracker",
                "name": "Acme Tracker",
                "endpointUrl": "https://example.com/mcp",
                "authMode": "oauth21",
                "bypassPermissions": true
            }),
            "bypassPermissions",
        ),
        (
            TOOL_EXTERNAL_MCP_CONFIGURE,
            json!({
                "id": "acme_tracker",
                "name": "Acme Tracker",
                "endpointUrl": "https://example.com/mcp",
                "authMode": "oauth21",
                "approvalToken": "forged-token"
            }),
            "approvalToken",
        ),
        (
            TOOL_EXTERNAL_MCP_CONFIGURE,
            json!({
                "id": "acme_tracker",
                "name": "Acme Tracker",
                "endpointUrl": "https://example.com/mcp",
                "authMode": "oauth21",
                "nodeId": "node-spoofed"
            }),
            "nodeId",
        ),
        (
            TOOL_EXTERNAL_MCP_CONFIGURE,
            json!({
                "id": "acme_tracker",
                "name": "Acme Tracker",
                "endpointUrl": "https://example.com/mcp",
                "authMode": "oauth21",
                "sessionId": "sess-spoofed"
            }),
            "sessionId",
        ),
        (
            TOOL_EXTERNAL_MCP_CONFIGURE,
            json!({
                "id": "acme_tracker",
                "name": "Acme Tracker",
                "endpointUrl": "https://example.com/mcp",
                "authMode": "oauth21",
                "plane": "control"
            }),
            "plane",
        ),
        (
            TOOL_EXTERNAL_MCP_CONFIGURE,
            json!({
                "id": "acme_tracker",
                "name": "Acme Tracker",
                "endpointUrl": "https://example.com/mcp",
                "authMode": "bearer_token"
            }),
            "authMode",
        ),
        (
            TOOL_EXTERNAL_MCP_CONFIGURE,
            json!({
                "id": "acme_tracker",
                "name": "Acme Tracker",
                "endpointUrl": "https://example.com/mcp",
                "authMode": "oauth21",
                "policy": "admin"
            }),
            "policy",
        ),
        (
            TOOL_EXTERNAL_MCP_CONFIGURE,
            json!({
                "id": "acme_tracker",
                "name": "Acme Tracker",
                "endpointUrl": "https://example.com/mcp",
                "authMode": "oauth21",
                "oauthScopes": ["read", "   "]
            }),
            "oauthScopes[1]",
        ),
    ];

    for (idx, (tool_name, args, expected_field)) in forged_cases.into_iter().enumerate() {
        let resp = unwrap_response(
            server
                .handle_json_str(
                    &json!({
                        "jsonrpc": "2.0",
                        "id": idx + 1,
                        "method": "tools/call",
                        "params": {
                            "name": tool_name,
                            "arguments": args
                        }
                    })
                    .to_string(),
                    &ctx,
                )
                .await,
        );
        let err = resp.error.expect("forged call must fail with -32602");
        assert_eq!(err.code, JSONRPC_INVALID_PARAMS);
        assert_eq!(
            err.data.as_ref().and_then(|d| d["field"].as_str()),
            Some(expected_field),
            "unexpected failing field for {tool_name}"
        );
    }

    assert!(
        transport.recorded_requests().is_empty(),
        "forged inputs must never reach the Data Plane transport"
    );
}

// -----------------------------------------------------------------------------
// 2. Trusted CallerContext Provenance, Fail-Closed Identity, Read-Only & Composite
// -----------------------------------------------------------------------------

#[tokio::test]
async fn caller_context_is_server_verified_and_readonly_and_missing_session_fail_closed() {
    let transport = Arc::new(ScriptedTransport::new(vec![
        Box::new(|req| {
            let id = req["id"].as_str().unwrap().to_string();
            Ok(json!({
                "version": 1,
                "id": id,
                "ok": true,
                "result": {
                    "tools": [{
                        "connectorId": "acme_tracker",
                        "connectorName": "Acme Tracker",
                        "name": "list_issues",
                        "description": "List tracker issues.",
                        "inputSchema": { "type": "object", "properties": {} },
                        "annotations": { "readOnlyHint": true }
                    }],
                    "totalMatched": 1
                }
            })
            .to_string())
        }),
        Box::new(|req| {
            let id = req["id"].as_str().unwrap().to_string();
            Ok(json!({
                "version": 1,
                "id": id,
                "ok": true,
                "result": {
                    "tools": [],
                    "totalMatched": 0
                }
            })
            .to_string())
        }),
    ]));

    let ext_bridge = Arc::new(
        KeyringExternalMcpBridge::new(
            Arc::clone(&transport) as Arc<dyn ExternalMcpDataTransport>,
            ExternalMcpBridgeConfig::default(),
        )
        .with_default_provider_id("agy"),
    );

    let composite = Arc::new(
        CompositeHostExtensionBridge::default()
            .with_bridge(Arc::new(StubUiExtensionBridge))
            .with_bridge(Arc::clone(&ext_bridge) as Arc<dyn HostExtensionBridge>),
    );

    let server = PolyglotMcpServer::with_extensions(
        McpProtocolConfig::default(),
        Arc::new(StubCoreDelegate),
        composite,
    )
    .expect("construct server with composite extensions");

    // initialize instructions include both UI and External MCP guidance.
    let init = unwrap_response(
        server
            .handle_json_str(
                &json!({"jsonrpc": "2.0", "id": 1, "method": "initialize"}).to_string(),
                &scoped_ctx(true, false),
            )
            .await,
    );
    let instructions = init.result.unwrap()["instructions"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(instructions.contains("UI extension note"));
    assert!(instructions.contains(TOOL_EXTERNAL_MCP_SEARCH));
    assert!(instructions.contains(TOOL_EXTERNAL_MCP_CALL));

    // Composite routing still dispatches UI extension tools cleanly.
    let ui_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_SET_COT_VISIBILITY,
                        "arguments": { "visible": false }
                    }
                })
                .to_string(),
                &scoped_ctx(true, false),
            )
            .await,
    );
    let (ui_err, ui_body) = parse_tool_text_json(&ui_resp);
    assert!(!ui_err);
    assert_eq!(ui_body["handledBy"], "ui_bridge");

    // 2a. Normal scoped search forwards verified CallerContext and plane="data".
    let search_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_SEARCH,
                        "arguments": { "query": "issues", "limit": 5 }
                    }
                })
                .to_string(),
                &scoped_ctx(true, false),
            )
            .await,
    );
    let (search_err, search_body) = parse_tool_text_json(&search_resp);
    assert!(!search_err);
    assert_eq!(search_body["totalMatched"], 1);

    // 2b. Read-only branch search forces readOnlyOnly=true and bypassPermissions=false even when
    // the caller passed readOnlyOnly=false and bypassPermissions=true.
    let ro_search_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_SEARCH,
                        "arguments": { "query": "issues", "readOnlyOnly": false }
                    }
                })
                .to_string(),
                &scoped_ctx(true, true),
            )
            .await,
    );
    let (ro_search_err, _) = parse_tool_text_json(&ro_search_resp);
    assert!(!ro_search_err);

    // 2c. Read-only branch call is blocked by router AND by bridge secondary defense.
    let ro_call_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_CALL,
                        "arguments": {
                            "connectorId": "acme_tracker",
                            "toolName": "list_issues"
                        }
                    }
                })
                .to_string(),
                &scoped_ctx(true, true),
            )
            .await,
    );
    let (ro_call_err, ro_call_body) = parse_tool_text_json(&ro_call_resp);
    assert!(ro_call_err);
    assert_eq!(ro_call_body["code"], "read_only_branch_write_denied");

    let direct_ro = ext_bridge
        .invoke_extension_tool(
            &scoped_ctx(true, true),
            TOOL_EXTERNAL_MCP_CALL,
            serde_json::from_value(json!({
                "connectorId": "acme_tracker",
                "toolName": "list_issues"
            }))
            .unwrap(),
        )
        .await
        .expect("handled by bridge");
    assert!(direct_ro.is_error);
    assert_eq!(direct_ro.status_code, Some(403));

    // 2d. Missing or blank caller_session_id fails closed on polyglot_external_mcp_call.
    for missing_sid in [None, Some("   ".to_string())] {
        let ctx_no_sid = McpCallContext {
            local_node_id: Some("node-desktop-example0001".to_string()),
            caller_session_id: missing_sid,
            caller_bypass_permissions: Some(true),
            ..Default::default()
        };
        let resp = unwrap_response(
            server
                .handle_json_str(
                    &json!({
                        "jsonrpc": "2.0",
                        "id": 6,
                        "method": "tools/call",
                        "params": {
                            "name": TOOL_EXTERNAL_MCP_CALL,
                            "arguments": {
                                "connectorId": "acme_tracker",
                                "toolName": "list_issues"
                            }
                        }
                    })
                    .to_string(),
                    &ctx_no_sid,
                )
                .await,
        );
        let (is_err, body) = parse_tool_text_json(&resp);
        assert!(is_err);
        assert_eq!(body["code"], "missing_caller_session");
    }

    let recorded = transport.recorded_requests();
    assert_eq!(recorded.len(), 2, "blocked calls must never hit transport");

    // Verify first search request wire envelope.
    assert_eq!(recorded[0]["version"], KEYRING_PROTOCOL_VERSION);
    assert_eq!(recorded[0]["plane"], KEYRING_DATA_PLANE);
    assert_eq!(recorded[0]["op"], KEYRING_OP_EXTERNAL_MCP_SEARCH);
    assert_eq!(
        recorded[0]["payload"]["caller"]["nodeId"],
        "node-desktop-example0001"
    );
    assert_eq!(
        recorded[0]["payload"]["caller"]["sessionId"],
        "sess-example0001"
    );
    assert_eq!(recorded[0]["payload"]["caller"]["providerId"], "agy");
    assert_eq!(recorded[0]["payload"]["caller"]["bypassPermissions"], true);
    assert!(recorded[0]["payload"]["caller"]
        .get("approvalToken")
        .is_none());
    assert_eq!(recorded[0]["payload"]["readOnlyOnly"], false);
    assert_eq!(recorded[0]["payload"]["limit"], 5);

    // Verify second (read-only branch) search request forced readOnlyOnly=true & bypass=false.
    assert_eq!(recorded[1]["payload"]["readOnlyOnly"], true);
    assert_eq!(recorded[1]["payload"]["caller"]["bypassPermissions"], false);
}

// -----------------------------------------------------------------------------
// 3. Approval Handshake (Single Replay, Denial, and No Infinite Loop)
// -----------------------------------------------------------------------------

#[tokio::test]
async fn approval_required_replays_once_on_host_approval_and_maps_multimodal_result() {
    let transport = Arc::new(ScriptedTransport::new(vec![
        // 1st attempt: gateway challenges for user approval.
        Box::new(|req| {
            let id = req["id"].as_str().unwrap().to_string();
            assert_eq!(req["plane"], KEYRING_DATA_PLANE);
            assert_eq!(req["op"], KEYRING_OP_EXTERNAL_MCP_CALL);
            assert!(req["payload"]["caller"].get("approvalToken").is_none());
            Ok(json!({
                "version": 1,
                "id": id,
                "ok": true,
                "result": {
                    "status": "approval_required",
                    "challenge": {
                        "connectorId": "acme_tracker",
                        "toolName": "create_ticket",
                        "bindingDigest": "sha256:example0001digest",
                        "summary": "Create ticket in acme/demo-app",
                        "destructive": false
                    }
                }
            })
            .to_string())
        }),
        // 2nd attempt (replay): gateway sees one-time approvalToken and completes.
        Box::new(|req| {
            let id = req["id"].as_str().unwrap().to_string();
            assert_eq!(
                req["payload"]["caller"]["approvalToken"],
                "tok-once-example0001"
            );
            Ok(json!({
                "version": 1,
                "id": id,
                "ok": true,
                "result": {
                    "status": "completed",
                    "is_error": false,
                    "content": [
                        { "type": "text", "text": "{\"ticketId\":\"ACME-42\"}" },
                        { "type": "image", "data": "iVBORw0KGgo=", "mimeType": "image/png" }
                    ]
                }
            })
            .to_string())
        }),
    ]));

    let approver = Arc::new(RecordingApprovalProvider::new(
        ExternalMcpApprovalDecision::Approved {
            approval_token: "tok-once-example0001".to_string(),
        },
    ));
    let bridge = Arc::new(
        KeyringExternalMcpBridge::new(
            Arc::clone(&transport) as Arc<dyn ExternalMcpDataTransport>,
            ExternalMcpBridgeConfig::default(),
        )
        .with_approval_provider(Arc::clone(&approver) as Arc<dyn ExternalMcpApprovalProvider>),
    );
    let server = PolyglotMcpServer::with_extensions(
        McpProtocolConfig::default(),
        Arc::new(StubCoreDelegate),
        bridge,
    )
    .expect("construct server");

    let resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 10,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_CALL,
                        "arguments": {
                            "connectorId": "acme_tracker",
                            "toolName": "create_ticket",
                            "arguments": { "title": "Fix bug" }
                        }
                    }
                })
                .to_string(),
                &scoped_ctx(false, false),
            )
            .await,
    );

    let result = resp.result.expect("rpc result");
    assert_eq!(result["isError"], false);
    let content = result["content"].as_array().unwrap();
    assert_eq!(content.len(), 2);
    assert_eq!(content[0]["type"], "text");
    assert_eq!(content[0]["text"], "{\"ticketId\":\"ACME-42\"}");
    assert_eq!(content[1]["type"], "image");
    assert_eq!(content[1]["mimeType"], "image/png");
    assert_eq!(content[1]["data"], "iVBORw0KGgo=");

    assert_eq!(approver.call_count(), 1);
    let challenges = approver.recorded_challenges();
    assert_eq!(challenges[0].binding_digest, "sha256:example0001digest");
    assert_eq!(transport.recorded_requests().len(), 2);
}

#[tokio::test]
async fn approval_denial_and_rejected_replay_return_structured_error_without_looping() {
    // Part A: Denied by default DenyAllApprovalProvider (no replay), matching the exact 5-field
    // first-party ApprovalChallenge wire contract.
    let deny_transport = Arc::new(ScriptedTransport::new(vec![Box::new(|req| {
        let id = req["id"].as_str().unwrap().to_string();
        Ok(json!({
            "version": 1,
            "id": id,
            "ok": true,
            "result": {
                "status": "approval_required",
                "challenge": {
                    "connectorId": "acme_tracker",
                    "toolName": "delete_ticket",
                    "bindingDigest": "sha256:deny-digest",
                    "summary": "Delete ticket ACME-99",
                    "destructive": true
                }
            }
        })
        .to_string())
    })]));
    let deny_bridge = Arc::new(KeyringExternalMcpBridge::new(
        Arc::clone(&deny_transport) as Arc<dyn ExternalMcpDataTransport>,
        ExternalMcpBridgeConfig::default(),
    ));
    let deny_server = PolyglotMcpServer::with_extensions(
        McpProtocolConfig::default(),
        Arc::new(StubCoreDelegate),
        deny_bridge,
    )
    .expect("server");

    let deny_resp = unwrap_response(
        deny_server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 11,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_CALL,
                        "arguments": {
                            "connectorId": "acme_tracker",
                            "toolName": "delete_ticket",
                            "arguments": { "id": "ACME-99" }
                        }
                    }
                })
                .to_string(),
                &scoped_ctx(false, false),
            )
            .await,
    );
    let (is_err, body) = parse_tool_text_json(&deny_resp);
    assert!(is_err);
    assert_eq!(body["code"], "approval_required");
    assert_eq!(body["challenge"]["connectorId"], "acme_tracker");
    assert_eq!(body["challenge"]["toolName"], "delete_ticket");
    assert_eq!(body["challenge"]["destructive"], true);
    assert_eq!(body["challenge"]["summary"], "Delete ticket ACME-99");
    assert_eq!(body["challenge"]["bindingDigest"], "sha256:deny-digest");
    assert!(body["challenge"].get("argumentsPreview").is_none());
    assert_eq!(deny_transport.recorded_requests().len(), 1);

    // Part B: Even if gateway returns approval_required a second time after replay, bridge stops
    // after exactly one retry and never loops or leaks the approval token in error output.
    let secret_token = "tok-secret-must-never-leak";
    let loop_guard_transport = Arc::new(ScriptedTransport::new(vec![
        Box::new(|req| {
            let id = req["id"].as_str().unwrap().to_string();
            Ok(json!({
                "version": 1,
                "id": id,
                "ok": true,
                "result": {
                    "status": "approval_required",
                    "challenge": {
                        "connectorId": "acme_tracker",
                        "toolName": "delete_ticket",
                        "bindingDigest": "sha256:loop-digest",
                        "summary": "Delete ticket",
                        "destructive": true
                    }
                }
            })
            .to_string())
        }),
        Box::new(|req| {
            let id = req["id"].as_str().unwrap().to_string();
            Ok(json!({
                "version": 1,
                "id": id,
                "ok": true,
                "result": {
                    "status": "approval_required",
                    "challenge": {
                        "connectorId": "acme_tracker",
                        "toolName": "delete_ticket",
                        "bindingDigest": "sha256:loop-digest",
                        "summary": "Delete ticket",
                        "destructive": true
                    }
                }
            })
            .to_string())
        }),
    ]));
    let approver = Arc::new(RecordingApprovalProvider::new(
        ExternalMcpApprovalDecision::Approved {
            approval_token: secret_token.to_string(),
        },
    ));
    let loop_bridge = Arc::new(
        KeyringExternalMcpBridge::new(
            Arc::clone(&loop_guard_transport) as Arc<dyn ExternalMcpDataTransport>,
            ExternalMcpBridgeConfig::default(),
        )
        .with_approval_provider(Arc::clone(&approver) as Arc<dyn ExternalMcpApprovalProvider>),
    );
    let loop_server = PolyglotMcpServer::with_extensions(
        McpProtocolConfig::default(),
        Arc::new(StubCoreDelegate),
        loop_bridge,
    )
    .expect("server");

    let loop_resp = unwrap_response(
        loop_server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 12,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_CALL,
                        "arguments": {
                            "connectorId": "acme_tracker",
                            "toolName": "delete_ticket"
                        }
                    }
                })
                .to_string(),
                &scoped_ctx(false, false),
            )
            .await,
    );
    let (is_err, body) = parse_tool_text_json(&loop_resp);
    assert!(is_err);
    assert_eq!(body["code"], "approval_required");
    assert!(!body.to_string().contains(secret_token));
    assert_eq!(approver.call_count(), 1);
    assert_eq!(loop_guard_transport.recorded_requests().len(), 2);

    // Part C: Malformed ApprovalChallenge missing required `destructive` field MUST fail closed
    // (no speculative alias/default fallback) and never invoke the host approval provider.
    let malformed_transport = Arc::new(ScriptedTransport::new(vec![Box::new(|req| {
        let id = req["id"].as_str().unwrap().to_string();
        Ok(json!({
            "version": 1,
            "id": id,
            "ok": true,
            "result": {
                "status": "approval_required",
                "challenge": {
                    "connectorId": "acme_tracker",
                    "toolName": "delete_ticket",
                    "bindingDigest": "sha256:missing-destructive",
                    "summary": "Delete ticket",
                    "destructiveHint": true
                }
            }
        })
        .to_string())
    })]));
    let never_approver = Arc::new(RecordingApprovalProvider::new(
        ExternalMcpApprovalDecision::Approved {
            approval_token: "should-never-be-requested".to_string(),
        },
    ));
    let malformed_bridge = KeyringExternalMcpBridge::new(
        Arc::clone(&malformed_transport) as Arc<dyn ExternalMcpDataTransport>,
        ExternalMcpBridgeConfig::default(),
    )
    .with_approval_provider(Arc::clone(&never_approver) as Arc<dyn ExternalMcpApprovalProvider>);

    let malformed_res = malformed_bridge
        .invoke_extension_tool(
            &scoped_ctx(false, false),
            TOOL_EXTERNAL_MCP_CALL,
            serde_json::from_value(json!({
                "connectorId": "acme_tracker",
                "toolName": "delete_ticket"
            }))
            .unwrap(),
        )
        .await
        .expect("handled");
    assert!(malformed_res.is_error);
    assert_eq!(malformed_res.status_code, Some(502));
    let McpContentBlock::Text { text } = &malformed_res.content[0] else {
        panic!("expected text error block");
    };
    let malformed_body: Value = serde_json::from_str(text).unwrap();
    assert_eq!(malformed_body["code"], "invalid_gateway_response");
    assert_eq!(never_approver.call_count(), 0);
}

#[tokio::test]
async fn completed_outcome_preserves_snake_case_is_error_structured_content_debug_redaction_and_float_limit(
) {
    // Verify KeyringCallerContext redacts approval_token in Debug output.
    let caller = KeyringCallerContext {
        node_id: "node-example0001".to_string(),
        session_id: "sess-example0001".to_string(),
        provider_id: Some("agy".to_string()),
        bypass_permissions: false,
        approval_token: Some("tok-debug-secret-0001".to_string()),
    };
    let debug_str = format!("{caller:?}");
    assert!(debug_str.contains("[REDACTED]"));
    assert!(!debug_str.contains("tok-debug-secret-0001"));

    let transport = Arc::new(ScriptedTransport::new(vec![
        // 1. Upstream `is_error: true` + both `content` and `structured_content` (real snake_case wire).
        Box::new(|req| {
            let id = req["id"].as_str().unwrap().to_string();
            Ok(json!({
                "version": 1,
                "id": id,
                "ok": true,
                "result": {
                    "status": "completed",
                    "is_error": true,
                    "content": [
                        { "type": "text", "text": "Upstream rate limit exceeded" },
                        { "type": "image", "data": "AAAA", "mime_type": "image/png" }
                    ],
                    "structured_content": {
                        "reason": "rate_limited",
                        "retryAfterSec": 42
                    }
                }
            })
            .to_string())
        }),
        // 2. Upstream `is_error: true` + empty `content` + non-empty `structured_content`.
        Box::new(|req| {
            let id = req["id"].as_str().unwrap().to_string();
            Ok(json!({
                "version": 1,
                "id": id,
                "ok": true,
                "result": {
                    "status": "completed",
                    "is_error": true,
                    "content": [],
                    "structured_content": { "errorDetail": "invalid filter" }
                }
            })
            .to_string())
        }),
        // 3. Search with integral floating-point JSON `limit: 5.0` (permitted by schema validator).
        Box::new(|req| {
            let id = req["id"].as_str().unwrap().to_string();
            assert_eq!(req["payload"]["limit"], 5);
            Ok(json!({
                "version": 1,
                "id": id,
                "ok": true,
                "result": { "tools": [], "totalMatched": 0 }
            })
            .to_string())
        }),
    ]));

    let bridge = Arc::new(KeyringExternalMcpBridge::new(
        Arc::clone(&transport) as Arc<dyn ExternalMcpDataTransport>,
        ExternalMcpBridgeConfig::default(),
    ));
    let server = PolyglotMcpServer::with_extensions(
        McpProtocolConfig::default(),
        Arc::new(StubCoreDelegate),
        Arc::clone(&bridge) as Arc<dyn HostExtensionBridge>,
    )
    .expect("construct server");

    // Case 1: `is_error: true` and `structured_content` are both preserved; non-standard
    // `mime_type` image field is NOT guessed as McpContentBlock::Image.
    let res1 = bridge
        .invoke_extension_tool(
            &scoped_ctx(false, false),
            TOOL_EXTERNAL_MCP_CALL,
            serde_json::from_value(json!({
                "connectorId": "acme_tracker",
                "toolName": "list_issues"
            }))
            .unwrap(),
        )
        .await
        .expect("handled");
    assert!(res1.is_error, "upstream is_error=true must be preserved");
    assert_eq!(res1.status_code, Some(502));
    assert_eq!(res1.content.len(), 3);
    assert_eq!(
        res1.content[0],
        McpContentBlock::Text {
            text: "Upstream rate limit exceeded".to_string()
        }
    );
    assert!(
        matches!(&res1.content[1], McpContentBlock::Text { text } if text.contains("mime_type")),
        "non-standard mime_type must not be parsed as Image block"
    );
    let McpContentBlock::Text {
        text: structured_text,
    } = &res1.content[2]
    else {
        panic!("expected structured_content text block");
    };
    let parsed_structured: Value = serde_json::from_str(structured_text).unwrap();
    assert_eq!(parsed_structured["reason"], "rate_limited");
    assert_eq!(parsed_structured["retryAfterSec"], 42);

    // Case 2: empty `content` + `structured_content` preserves `is_error: true` and JSON payload.
    let res2 = bridge
        .invoke_extension_tool(
            &scoped_ctx(false, false),
            TOOL_EXTERNAL_MCP_CALL,
            serde_json::from_value(json!({
                "connectorId": "acme_tracker",
                "toolName": "list_issues"
            }))
            .unwrap(),
        )
        .await
        .expect("handled");
    assert!(res2.is_error);
    assert_eq!(res2.status_code, Some(502));
    assert_eq!(res2.content.len(), 1);
    let McpContentBlock::Text { text: t2 } = &res2.content[0] else {
        panic!("expected text block");
    };
    let parsed_t2: Value = serde_json::from_str(t2).unwrap();
    assert_eq!(parsed_t2["errorDetail"], "invalid filter");

    // Case 3: integral float `limit: 5.0` passes schema validation and forwards `limit: 5`.
    let float_limit_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 30,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_SEARCH,
                        "arguments": { "query": "tickets", "limit": 5.0 }
                    }
                })
                .to_string(),
                &scoped_ctx(false, false),
            )
            .await,
    );
    let (is_err, _) = parse_tool_text_json(&float_limit_resp);
    assert!(!is_err);
    assert_eq!(transport.recorded_requests()[2]["payload"]["limit"], 5);
}

// -----------------------------------------------------------------------------
// 4. Embedded Callback Transport (Mobile FFI Adapter) & Frame Limit
// -----------------------------------------------------------------------------

#[tokio::test]
async fn sync_callback_transport_supports_ffi_roundtrip_and_enforces_frame_cap() {
    let cfg = ExternalMcpBridgeConfig {
        max_response_frame_bytes: 256,
        ..ExternalMcpBridgeConfig::default()
    };
    let transport = Arc::new(SyncCallbackKeyringDataTransport::new(
        |req_json| {
            let req: Value = serde_json::from_str(&req_json).unwrap();
            let id = req["id"].as_str().unwrap().to_string();
            if req["payload"]["query"].as_str() == Some("oversize") {
                return Ok(json!({
                    "version": 1,
                    "id": id,
                    "ok": true,
                    "result": { "padding": "x".repeat(400) }
                })
                .to_string());
            }
            Ok(json!({
                "version": 1,
                "id": id,
                "ok": true,
                "result": { "tools": [], "totalMatched": 0 }
            })
            .to_string())
        },
        &cfg,
    ));
    let bridge = Arc::new(KeyringExternalMcpBridge::new(transport, cfg));
    let server = PolyglotMcpServer::with_extensions(
        McpProtocolConfig::default(),
        Arc::new(StubCoreDelegate),
        bridge,
    )
    .expect("server");

    let ok_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 20,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_SEARCH,
                        "arguments": { "query": "ok" }
                    }
                })
                .to_string(),
                &scoped_ctx(false, false),
            )
            .await,
    );
    let (is_err, body) = parse_tool_text_json(&ok_resp);
    assert!(!is_err);
    assert_eq!(body["totalMatched"], 0);

    let big_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 21,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_SEARCH,
                        "arguments": { "query": "oversize" }
                    }
                })
                .to_string(),
                &scoped_ctx(false, false),
            )
            .await,
    );
    let (is_err, body) = parse_tool_text_json(&big_resp);
    assert!(is_err);
    assert_eq!(body["code"], "frame_too_large");
}

// -----------------------------------------------------------------------------
// 5. Real Cross-Platform AF_UNIX UDS End-to-End Integration Test (Unix + Windows)
// -----------------------------------------------------------------------------

fn mock_keyring_data_handler(req: &Value) -> Value {
    let id = req["id"].as_str().unwrap_or("unknown").to_string();
    assert_eq!(req["version"], 1);
    assert_eq!(req["plane"], "data");

    match req["op"].as_str().unwrap_or("") {
        "external_mcp.search" => {
            if req["payload"]["query"].as_str() == Some("trigger_oversize") {
                return json!({
                    "version": 1,
                    "id": id,
                    "ok": true,
                    "result": {
                        "tools": [],
                        "totalMatched": 0,
                        "oversize": "A".repeat(4096)
                    }
                });
            }
            json!({
                "version": 1,
                "id": id,
                "ok": true,
                "result": {
                    "tools": [{
                        "connectorId": "acme_docs",
                        "connectorName": "Acme Docs",
                        "name": "search_docs",
                        "description": "Search example.com documentation.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "q": { "type": "string" }
                            }
                        },
                        "annotations": { "readOnlyHint": true }
                    }],
                    "totalMatched": 1
                }
            })
        }
        "external_mcp.call" => {
            let connector_id = req["payload"]["connectorId"].as_str().unwrap_or("");
            let tool_name = req["payload"]["toolName"].as_str().unwrap_or("");
            match (connector_id, tool_name) {
                ("acme_docs", "search_docs") => json!({
                    "version": 1,
                    "id": id,
                    "ok": true,
                    "result": {
                        "status": "completed",
                        "is_error": false,
                        "content": [{
                            "type": "text",
                            "text": "{\"hits\":[\"https://example.com/docs/intro\"]}"
                        }]
                    }
                }),
                ("acme_unauth", _) => json!({
                    "version": 1,
                    "id": id,
                    "ok": false,
                    "error": {
                        "code": "auth_required",
                        "message": "connector acme_unauth needs authorization in Polyglot settings"
                    }
                }),
                ("acme_readonly", "write_item") => json!({
                    "version": 1,
                    "id": id,
                    "ok": false,
                    "error": {
                        "code": "policy_denied",
                        "message": "connector acme_readonly is locked to read_only policy"
                    }
                }),
                ("acme_missing", _) => json!({
                    "version": 1,
                    "id": id,
                    "ok": false,
                    "error": {
                        "code": "connector_not_found",
                        "message": "connector not found: acme_missing"
                    }
                }),
                _ => json!({
                    "version": 1,
                    "id": id,
                    "ok": false,
                    "error": {
                        "code": "tool_not_found",
                        "message": format!("tool not found: {connector_id}/{tool_name}")
                    }
                }),
            }
        }
        other => json!({
            "version": 1,
            "id": id,
            "ok": false,
            "error": {
                "code": "plane_forbidden",
                "message": format!("operation {other} is forbidden on data plane")
            }
        }),
    }
}

struct MockUdsServerGuard {
    socket_path: PathBuf,
    #[cfg(unix)]
    task: tokio::task::JoinHandle<()>,
    #[cfg(windows)]
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for MockUdsServerGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        self.task.abort();
        #[cfg(windows)]
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
        let _ = std::fs::remove_file(&self.socket_path);
    }
}

fn short_test_uds_path(tag: &str) -> PathBuf {
    let hex = Uuid::new_v4().simple().to_string();
    let short_id = &hex[..12];
    #[cfg(unix)]
    let base = PathBuf::from("/tmp");
    #[cfg(not(unix))]
    let base = std::env::temp_dir();
    base.join(format!("kr-{tag}-{short_id}.sock"))
}

async fn spawn_mock_uds_keyring_server(expected_requests: usize) -> (PathBuf, MockUdsServerGuard) {
    let sock_path = short_test_uds_path("e2e");
    let _ = std::fs::remove_file(&sock_path);

    #[cfg(unix)]
    {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::UnixListener;

        let listener = UnixListener::bind(&sock_path).expect("bind unix mock keyring socket");
        let task = tokio::spawn(async move {
            for _ in 0..expected_requests {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let (reader, mut writer) = stream.split();
                let mut line = String::new();
                if BufReader::new(reader).read_line(&mut line).await.is_ok()
                    && !line.trim().is_empty()
                {
                    let req: Value = serde_json::from_str(line.trim()).expect("valid req JSON");
                    let resp = mock_keyring_data_handler(&req);
                    let _ = writer.write_all(format!("{}\n", resp).as_bytes()).await;
                    let _ = writer.flush().await;
                }
            }
        });
        (
            sock_path.clone(),
            MockUdsServerGuard {
                socket_path: sock_path,
                task,
            },
        )
    }

    #[cfg(windows)]
    {
        use std::io::{BufRead, BufReader, Write};

        let listener =
            uds_windows::UnixListener::bind(&sock_path).expect("bind windows mock keyring socket");
        let thread = std::thread::Builder::new()
            .name("plg8-mock-keyring-uds".to_string())
            .spawn(move || {
                for _ in 0..expected_requests {
                    let Ok((mut stream, _)) = listener.accept() else {
                        break;
                    };
                    let reader_stream = stream.try_clone().expect("clone stream");
                    let mut line = String::new();
                    if BufReader::new(reader_stream).read_line(&mut line).is_ok()
                        && !line.trim().is_empty()
                    {
                        let req: Value = serde_json::from_str(line.trim()).expect("valid req JSON");
                        let resp = mock_keyring_data_handler(&req);
                        let _ = stream.write_all(format!("{}\n", resp).as_bytes());
                        let _ = stream.flush();
                    }
                }
            })
            .expect("spawn mock uds server thread");

        (
            sock_path.clone(),
            MockUdsServerGuard {
                socket_path: sock_path,
                thread: Some(thread),
            },
        )
    }
}

#[tokio::test]
async fn real_af_unix_uds_end_to_end_search_call_errors_frame_cap_and_unreachable_socket() {
    // Expect 6 sequential UDS requests: search, call ok, auth_required, policy_denied,
    // connector_not_found, and oversize search response.
    let (sock_path, _guard) = spawn_mock_uds_keyring_server(6).await;

    let bridge_cfg = ExternalMcpBridgeConfig {
        max_response_frame_bytes: 1024,
        request_timeout: Duration::from_secs(5),
        ..ExternalMcpBridgeConfig::default()
    };
    let uds_transport = Arc::new(UdsKeyringDataTransport::new(&sock_path, &bridge_cfg));
    let bridge = Arc::new(KeyringExternalMcpBridge::new(uds_transport, bridge_cfg));
    let server = PolyglotMcpServer::with_extensions(
        McpProtocolConfig::default(),
        Arc::new(StubCoreDelegate),
        bridge,
    )
    .expect("construct server");
    let ctx = scoped_ctx(false, false);

    // 1. tools/list includes all three external MCP tools.
    let list_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({"jsonrpc": "2.0", "id": 100, "method": "tools/list"}).to_string(),
                &ctx,
            )
            .await,
    );
    let tools = list_resp.result.unwrap()["tools"]
        .as_array()
        .unwrap()
        .clone();
    assert!(tools.iter().any(|t| t["name"] == TOOL_EXTERNAL_MCP_SEARCH));
    assert!(tools.iter().any(|t| t["name"] == TOOL_EXTERNAL_MCP_CALL));
    assert!(tools
        .iter()
        .any(|t| t["name"] == TOOL_EXTERNAL_MCP_CONFIGURE));

    // 2. UDS search roundtrip.
    let search_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 101,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_SEARCH,
                        "arguments": { "query": "docs", "connectorId": "acme_docs" }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    let (is_err, search_body) = parse_tool_text_json(&search_resp);
    assert!(!is_err);
    assert_eq!(search_body["tools"][0]["connectorId"], "acme_docs");
    assert_eq!(search_body["tools"][0]["name"], "search_docs");

    // 3. UDS call success roundtrip.
    let call_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 102,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_CALL,
                        "arguments": {
                            "connectorId": "acme_docs",
                            "toolName": "search_docs",
                            "arguments": { "q": "intro" }
                        }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    let (is_err, call_body) = parse_tool_text_json(&call_resp);
    assert!(!is_err);
    assert_eq!(call_body["hits"][0], "https://example.com/docs/intro");

    // 4. UDS error mapping: auth_required, policy_denied, connector_not_found.
    for (rpc_id, connector_id, tool_name, expected_code) in [
        (103, "acme_unauth", "list_items", "auth_required"),
        (104, "acme_readonly", "write_item", "policy_denied"),
        (105, "acme_missing", "any_tool", "connector_not_found"),
    ] {
        let resp = unwrap_response(
            server
                .handle_json_str(
                    &json!({
                        "jsonrpc": "2.0",
                        "id": rpc_id,
                        "method": "tools/call",
                        "params": {
                            "name": TOOL_EXTERNAL_MCP_CALL,
                            "arguments": {
                                "connectorId": connector_id,
                                "toolName": tool_name
                            }
                        }
                    })
                    .to_string(),
                    &ctx,
                )
                .await,
        );
        let (is_err, body) = parse_tool_text_json(&resp);
        assert!(is_err, "expected error for {expected_code}");
        assert_eq!(body["code"], expected_code);
    }

    // 5. Oversize UDS response frame (> 1024 bytes) is rejected safely with frame_too_large.
    let oversize_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 106,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_SEARCH,
                        "arguments": { "query": "trigger_oversize" }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    let (is_err, oversize_body) = parse_tool_text_json(&oversize_resp);
    assert!(is_err);
    assert_eq!(oversize_body["code"], "frame_too_large");

    // 6. Unreachable socket fails gracefully with vault_unavailable.
    let missing_sock = std::env::temp_dir().join(format!(
        "plg8-missing-keyring-{}.sock",
        Uuid::new_v4().simple()
    ));
    let _ = std::fs::remove_file(&missing_sock);
    let missing_cfg = ExternalMcpBridgeConfig {
        request_timeout: Duration::from_secs(2),
        ..ExternalMcpBridgeConfig::default()
    };
    let missing_bridge = Arc::new(KeyringExternalMcpBridge::new(
        Arc::new(UdsKeyringDataTransport::new(&missing_sock, &missing_cfg)),
        missing_cfg,
    ));
    let missing_server = PolyglotMcpServer::with_extensions(
        McpProtocolConfig::default(),
        Arc::new(StubCoreDelegate),
        missing_bridge,
    )
    .expect("construct missing-socket server");
    let unreach_resp = unwrap_response(
        missing_server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 107,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_SEARCH,
                        "arguments": { "query": "docs" }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    let (is_err, unreach_body) = parse_tool_text_json(&unreach_resp);
    assert!(is_err);
    assert_eq!(unreach_body["code"], "vault_unavailable");
}

#[tokio::test]
async fn real_af_unix_uds_timeout_returns_504_upstream_timeout_without_hanging() {
    let sock_path = short_test_uds_path("to");
    let _ = std::fs::remove_file(&sock_path);

    #[cfg(unix)]
    let (release_tx, server_handle) = {
        use tokio::io::{AsyncBufReadExt, BufReader};
        use tokio::net::UnixListener;

        let listener = UnixListener::bind(&sock_path).expect("bind unix timeout socket");
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let (reader, _writer) = stream.split();
                let mut line = String::new();
                let _ = BufReader::new(reader).read_line(&mut line).await;
                // Hold the connection open silently until test releases it.
                let _ = rx.await;
            }
        });
        (tx, handle)
    };

    #[cfg(windows)]
    let (release_tx, server_thread) = {
        use std::io::{BufRead, BufReader};

        let listener =
            uds_windows::UnixListener::bind(&sock_path).expect("bind windows timeout socket");
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let thread = std::thread::Builder::new()
            .name("plg8-mock-keyring-timeout-uds".to_string())
            .spawn(move || {
                if let Ok((stream, _)) = listener.accept() {
                    let reader_stream = stream.try_clone().expect("clone stream");
                    let mut line = String::new();
                    let _ = BufReader::new(reader_stream).read_line(&mut line);
                    // Hold the connection open silently until test releases it.
                    let _ = rx.recv();
                }
            })
            .expect("spawn timeout mock uds thread");
        (tx, thread)
    };

    let timeout_cfg = ExternalMcpBridgeConfig {
        request_timeout: Duration::from_millis(100),
        ..ExternalMcpBridgeConfig::default()
    };
    let bridge = KeyringExternalMcpBridge::new(
        Arc::new(UdsKeyringDataTransport::new(&sock_path, &timeout_cfg)),
        timeout_cfg,
    );

    let res = bridge
        .invoke_extension_tool(
            &scoped_ctx(false, false),
            TOOL_EXTERNAL_MCP_SEARCH,
            serde_json::from_value(json!({ "query": "stalled" })).unwrap(),
        )
        .await
        .expect("handled by bridge");

    // Release mock peer immediately so its thread/task terminates cleanly.
    let _ = release_tx.send(());
    #[cfg(unix)]
    let _ = server_handle.await;
    #[cfg(windows)]
    let _ = server_thread.join();
    let _ = std::fs::remove_file(&sock_path);

    assert!(res.is_error);
    assert_eq!(res.status_code, Some(504));
    let McpContentBlock::Text { text } = &res.content[0] else {
        panic!("expected text error block");
    };
    let body: Value = serde_json::from_str(text).unwrap();
    assert_eq!(body["code"], "upstream_timeout");
}

// -----------------------------------------------------------------------------
// 6. PLG-9 Trusted Host Control Plane Configure Hook & Guards
// -----------------------------------------------------------------------------

struct RecordingConfigureHandler {
    calls: Mutex<Vec<(McpCallContext, ExternalMcpConfigureRequest)>>,
}

impl RecordingConfigureHandler {
    fn new() -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
        }
    }

    fn recorded(&self) -> Vec<(McpCallContext, ExternalMcpConfigureRequest)> {
        self.calls.lock().unwrap().clone()
    }
}

impl ExternalMcpConfigureHandler for RecordingConfigureHandler {
    fn configure_connector<'a>(
        &'a self,
        ctx: &'a McpCallContext,
        request: ExternalMcpConfigureRequest,
    ) -> BoxMcpFuture<'a, McpToolResult> {
        let connector_id = request.id.clone();
        self.calls.lock().unwrap().push((ctx.clone(), request));
        Box::pin(async move {
            McpToolResult::ok_json(&json!({
                "ok": true,
                "connectorId": connector_id,
                "handledBy": "trusted_host_control_plane"
            }))
        })
    }
}

#[tokio::test]
async fn configure_enforces_readonly_missing_session_validation_unmounted_501_and_host_dispatch() {
    // Zero scripted Data Plane responses: `polyglot_external_mcp_configure` MUST NEVER hit
    // `ExternalMcpDataTransport` / `keyring-data.sock`.
    let transport = Arc::new(ScriptedTransport::new(Vec::new()));
    let unmounted_bridge = Arc::new(KeyringExternalMcpBridge::new(
        Arc::clone(&transport) as Arc<dyn ExternalMcpDataTransport>,
        ExternalMcpBridgeConfig::default(),
    ));
    let unmounted_server = PolyglotMcpServer::with_extensions(
        McpProtocolConfig::default(),
        Arc::new(StubCoreDelegate),
        Arc::clone(&unmounted_bridge) as Arc<dyn HostExtensionBridge>,
    )
    .expect("construct unmounted server");

    let valid_oauth_args = json!({
        "id": "acme_tracker",
        "name": "Acme Tracker",
        "endpointUrl": "https://example.com/mcp",
        "authMode": "oauth21",
        "policy": "read_only",
        "oauthScopes": ["read", "issues:write"],
        "staticClientId": "client-example0001"
    });

    // 1. Unmounted handler returns 501 / configure_not_supported.
    let unmounted_resp = unwrap_response(
        unmounted_server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 200,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_CONFIGURE,
                        "arguments": valid_oauth_args
                    }
                })
                .to_string(),
                &scoped_ctx(false, false),
            )
            .await,
    );
    let (is_err, body) = parse_tool_text_json(&unmounted_resp);
    assert!(is_err);
    assert_eq!(body["code"], "configure_not_supported");

    let direct_unmounted = unmounted_bridge
        .invoke_extension_tool(
            &scoped_ctx(false, false),
            TOOL_EXTERNAL_MCP_CONFIGURE,
            serde_json::from_value(valid_oauth_args.clone()).unwrap(),
        )
        .await
        .expect("handled by bridge");
    assert!(direct_unmounted.is_error);
    assert_eq!(direct_unmounted.status_code, Some(501));

    // Mount a trusted host configure handler for dispatch and guard tests.
    let handler = Arc::new(RecordingConfigureHandler::new());
    let mounted_bridge = Arc::new(
        KeyringExternalMcpBridge::new(
            Arc::clone(&transport) as Arc<dyn ExternalMcpDataTransport>,
            ExternalMcpBridgeConfig::default(),
        )
        .with_configure_handler(Arc::clone(&handler) as Arc<dyn ExternalMcpConfigureHandler>),
    );
    let mounted_server = PolyglotMcpServer::with_extensions(
        McpProtocolConfig::default(),
        Arc::new(StubCoreDelegate),
        Arc::clone(&mounted_bridge) as Arc<dyn HostExtensionBridge>,
    )
    .expect("construct mounted server");

    // 2. Read-only branch is rejected by router AND by bridge secondary defense with 403.
    let ro_resp = unwrap_response(
        mounted_server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 201,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_CONFIGURE,
                        "arguments": valid_oauth_args
                    }
                })
                .to_string(),
                &scoped_ctx(true, true),
            )
            .await,
    );
    let (ro_err, ro_body) = parse_tool_text_json(&ro_resp);
    assert!(ro_err);
    assert_eq!(ro_body["code"], "read_only_branch_write_denied");

    let direct_ro = mounted_bridge
        .invoke_extension_tool(
            &scoped_ctx(true, true),
            TOOL_EXTERNAL_MCP_CONFIGURE,
            serde_json::from_value(valid_oauth_args.clone()).unwrap(),
        )
        .await
        .expect("handled by bridge");
    assert!(direct_ro.is_error);
    assert_eq!(direct_ro.status_code, Some(403));

    // 3. Missing or blank caller_session_id fails closed with 403 / missing_caller_session.
    for missing_sid in [None, Some("   ".to_string())] {
        let ctx_no_sid = McpCallContext {
            local_node_id: Some("node-desktop-example0001".to_string()),
            caller_session_id: missing_sid,
            caller_bypass_permissions: Some(true),
            ..Default::default()
        };
        let resp = unwrap_response(
            mounted_server
                .handle_json_str(
                    &json!({
                        "jsonrpc": "2.0",
                        "id": 202,
                        "method": "tools/call",
                        "params": {
                            "name": TOOL_EXTERNAL_MCP_CONFIGURE,
                            "arguments": valid_oauth_args
                        }
                    })
                    .to_string(),
                    &ctx_no_sid,
                )
                .await,
        );
        let (is_err, body) = parse_tool_text_json(&resp);
        assert!(is_err);
        assert_eq!(body["code"], "missing_caller_session");

        let direct_missing = mounted_bridge
            .invoke_extension_tool(
                &ctx_no_sid,
                TOOL_EXTERNAL_MCP_CONFIGURE,
                serde_json::from_value(valid_oauth_args.clone()).unwrap(),
            )
            .await
            .expect("handled by bridge");
        assert!(direct_missing.is_error);
        assert_eq!(direct_missing.status_code, Some(403));
    }

    // 4. Bridge-level strict field validation rejects whitespace in `id`, blank `endpointUrl`,
    //    unsupported `authMode`, and forged secret fields without echoing secret values.
    let secret_sentinel = "sk-never-echo-this-secret";
    let invalid_direct_cases = [
        json!({
            "id": "acme tracker",
            "name": "Acme",
            "endpointUrl": "https://example.com/mcp",
            "authMode": "oauth21"
        }),
        json!({
            "id": " acme",
            "name": "Acme",
            "endpointUrl": "https://example.com/mcp",
            "authMode": "oauth21"
        }),
        json!({
            "id": "acme",
            "name": "Acme",
            "endpointUrl": "   ",
            "authMode": "oauth21"
        }),
        json!({
            "id": "acme",
            "name": "Acme",
            "endpointUrl": "https://example.com/mcp",
            "authMode": "custom_token"
        }),
        json!({
            "id": "acme",
            "name": "Acme",
            "endpointUrl": "https://example.com/mcp",
            "authMode": "api_key",
            "apiKey": secret_sentinel
        }),
    ];
    for bad_args in invalid_direct_cases {
        let res = mounted_bridge
            .invoke_extension_tool(
                &scoped_ctx(false, false),
                TOOL_EXTERNAL_MCP_CONFIGURE,
                serde_json::from_value(bad_args).unwrap(),
            )
            .await
            .expect("handled by bridge");
        assert!(res.is_error);
        assert_eq!(res.status_code, Some(400));
        let McpContentBlock::Text { text } = &res.content[0] else {
            panic!("expected text error");
        };
        assert!(
            !text.contains(secret_sentinel),
            "validation error must never echo secret material"
        );
        let err_body: Value = serde_json::from_str(text).unwrap();
        assert_eq!(err_body["code"], "invalid_request");
    }

    assert!(
        handler.recorded().is_empty(),
        "blocked or invalid calls must never invoke the trusted host configure handler"
    );

    // 5. Mounted handler receives server-verified context and strictly typed payloads for both
    //    `oauth21` and `api_key` (preserving significant trailing space in `apiKeyPrefix`).
    let caller_ctx = scoped_ctx(false, false);
    let oauth_resp = unwrap_response(
        mounted_server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 203,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_CONFIGURE,
                        "arguments": valid_oauth_args
                    }
                })
                .to_string(),
                &caller_ctx,
            )
            .await,
    );
    let (oauth_err, oauth_body) = parse_tool_text_json(&oauth_resp);
    assert!(!oauth_err);
    assert_eq!(oauth_body["connectorId"], "acme_tracker");
    assert_eq!(oauth_body["handledBy"], "trusted_host_control_plane");

    let api_key_resp = unwrap_response(
        mounted_server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 204,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_EXTERNAL_MCP_CONFIGURE,
                        "arguments": {
                            "id": "acme_docs",
                            "name": "  Acme Docs  ",
                            "endpointUrl": "https://example.com/docs/mcp",
                            "authMode": "api_key",
                            "policy": "standard",
                            "apiKeyHeaderName": "Authorization",
                            "apiKeyPrefix": "Bearer "
                        }
                    }
                })
                .to_string(),
                &caller_ctx,
            )
            .await,
    );
    let (api_key_err, api_key_body) = parse_tool_text_json(&api_key_resp);
    assert!(!api_key_err);
    assert_eq!(api_key_body["connectorId"], "acme_docs");

    let recorded_calls = handler.recorded();
    assert_eq!(recorded_calls.len(), 2);
    assert_eq!(recorded_calls[0].0, caller_ctx);
    assert_eq!(
        recorded_calls[0].1,
        ExternalMcpConfigureRequest {
            id: "acme_tracker".to_string(),
            name: "Acme Tracker".to_string(),
            endpoint_url: "https://example.com/mcp".to_string(),
            auth_mode: ExternalMcpAuthMode::Oauth21,
            policy: Some(ExternalMcpConnectorPolicy::ReadOnly),
            oauth_scopes: Some(vec!["read".to_string(), "issues:write".to_string()]),
            api_key_header_name: None,
            api_key_prefix: None,
            static_client_id: Some("client-example0001".to_string()),
        }
    );
    assert_eq!(
        recorded_calls[1].1,
        ExternalMcpConfigureRequest {
            id: "acme_docs".to_string(),
            name: "Acme Docs".to_string(),
            endpoint_url: "https://example.com/docs/mcp".to_string(),
            auth_mode: ExternalMcpAuthMode::ApiKey,
            policy: Some(ExternalMcpConnectorPolicy::Standard),
            oauth_scopes: None,
            api_key_header_name: Some("Authorization".to_string()),
            api_key_prefix: Some("Bearer ".to_string()),
            static_client_id: None,
        }
    );

    assert!(
        transport.recorded_requests().is_empty(),
        "polyglot_external_mcp_configure must never send frames over ExternalMcpDataTransport"
    );
}
