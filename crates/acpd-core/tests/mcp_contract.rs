//! Deterministic protocol contract test suite for the unified `polyglot_app` MCP protocol
//! (`ADR 0005`).
//!
//! Enforces three non-negotiable invariants on every `cargo test`:
//! 1. Documentation completeness (`initialize.instructions` + every tool & parameter description).
//! 2. Strict session-creation parameter symmetry between `polyglot_create_session` and
//!    `polyglot_send_to_session` (implicit session creation path) plus `bypassPermissions` inheritance.
//! 3. End-to-end JSON-RPC 2.0 `initialize` -> `tools/list` -> `tools/call` routing, host extension
//!    bridging, unknown-tool error codes, protocol guards, and invalid-argument validation.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use acpd_core::acp::JsonRpcFrame;
use acpd_core::config::McpProtocolConfig;
use acpd_core::engine::{AcpdEngine, AgentTransportFactory, ConnectedTransport, EngineConfig};
use acpd_core::hub::{Envelope, SendToSessionRequest};
use acpd_core::mcp::{
    build_core_tool_definitions, build_initialize_instructions, cot_visibility_extension_tool,
    resolve_implicit_bypass_permissions, resolve_session_bypass_permissions,
    standard_extension_tool_catalog, ui_mode_extension_tool, validate_tool_arguments, BoxMcpFuture,
    BypassPermissionEscalationError, HostExtensionBridge, McpCallContext, McpContentBlock,
    McpCoreDelegate, McpCoreInvocation, McpDispatchOutcome, McpRegistryError, McpTargetRoute,
    McpToolAnnotations, McpToolDefinition, McpToolRegistry, McpToolResult, PolyglotMcpServer,
    CORE_TOOL_NAMES, JSONRPC_INVALID_PARAMS, JSONRPC_INVALID_REQUEST, JSONRPC_METHOD_NOT_FOUND,
    JSONRPC_PARSE_ERROR, POLYGLOT_APP_MCP_SERVER_NAME, SHARED_SESSION_CREATION_PARAMS,
    TOOL_SET_COT_VISIBILITY, TOOL_SET_UI_MODE,
};
use acpd_core::provider::{load_provider_manifest_str, ProviderManifest};
use acpd_core::transport::JsonRpcPeer;
use serde_json::{json, Map, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

const AGY_MANIFEST_YAML: &str = include_str!("../../../spec/providers/antigravity.yaml");
const HUB_SCHEMA_RAW: &str = include_str!("../../../spec/hub-protocol-v1.schema.json");

struct InMemoryMockTransportFactory {
    recorded_session_new_mcp: Arc<Mutex<Vec<Value>>>,
}

impl InMemoryMockTransportFactory {
    fn new() -> (Self, Arc<Mutex<Vec<Value>>>) {
        let recorded = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                recorded_session_new_mcp: Arc::clone(&recorded),
            },
            recorded,
        )
    }
}

impl AgentTransportFactory for InMemoryMockTransportFactory {
    fn connect<'a>(
        &'a self,
        _manifest: &'a ProviderManifest,
        _working_dir: &'a str,
        _env_overrides: &'a BTreeMap<String, String>,
    ) -> Pin<Box<dyn Future<Output = acpd_core::error::Result<ConnectedTransport>> + Send + 'a>>
    {
        let recorded_mcp = Arc::clone(&self.recorded_session_new_mcp);
        Box::pin(async move {
            let (client_read, mut agent_write) = tokio::io::duplex(64 * 1024);
            let (mut agent_read, client_write) = tokio::io::duplex(64 * 1024);

            tokio::spawn(async move {
                let mut lines = BufReader::new(&mut agent_read).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let frame: JsonRpcFrame = match serde_json::from_str(&line) {
                        Ok(f) => f,
                        Err(_) => continue,
                    };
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
                        "session/new" => {
                            let mcp = frame
                                .params
                                .as_ref()
                                .and_then(|p| p.get("mcpServers"))
                                .cloned()
                                .unwrap_or_else(|| json!([]));
                            recorded_mcp.lock().unwrap().push(mcp);
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "sessionId": "acp-mcp-mock-1" }
                            })
                        }
                        "session/prompt" => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "stopReason": "end_turn" }
                        }),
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

#[derive(Default)]
struct RecordingCoreDelegate {
    invocations: Mutex<Vec<(McpCallContext, McpCoreInvocation)>>,
}

impl RecordingCoreDelegate {
    fn take_invocations(&self) -> Vec<(McpCallContext, McpCoreInvocation)> {
        std::mem::take(&mut *self.invocations.lock().unwrap())
    }
}

impl McpCoreDelegate for RecordingCoreDelegate {
    fn server_version(&self) -> String {
        "1.9.0-test".to_string()
    }

    fn invoke_core_tool<'a>(
        &'a self,
        ctx: &'a McpCallContext,
        invocation: McpCoreInvocation,
    ) -> BoxMcpFuture<'a, McpToolResult> {
        let tool_name = invocation.tool_name.clone();
        let route = invocation.route.clone();
        let effective_bypass = invocation.effective_bypass_permissions;
        self.invocations
            .lock()
            .unwrap()
            .push((ctx.clone(), invocation));
        Box::pin(async move {
            McpToolResult::ok_json(&json!({
                "ok": true,
                "handledBy": "core",
                "tool": tool_name,
                "route": route,
                "effectiveBypassPermissions": effective_bypass,
            }))
        })
    }
}

struct TestHostExtensionBridge {
    calls: Mutex<Vec<(String, Map<String, Value>)>>,
}

impl TestHostExtensionBridge {
    fn new() -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
        }
    }

    fn take_calls(&self) -> Vec<(String, Map<String, Value>)> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }
}

impl HostExtensionBridge for TestHostExtensionBridge {
    fn extension_tools(&self) -> Vec<McpToolDefinition> {
        vec![
            cot_visibility_extension_tool(),
            ui_mode_extension_tool(),
            McpToolDefinition {
                name: "host_capture_preview".to_string(),
                description: "Sample platform extension returning text and an inline image block."
                    .to_string(),
                annotations: McpToolAnnotations::read_only(),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "quality": {
                            "type": "integer",
                            "minimum": 10,
                            "maximum": 100,
                            "description": "JPEG compression quality between 10 and 100."
                        }
                    }
                }),
            },
        ]
    }

    fn additional_instructions(&self) -> Option<String> {
        Some("Host extension note: UI toggles are session-scoped by default.".to_string())
    }

    fn invoke_extension_tool<'a>(
        &'a self,
        ctx: &'a McpCallContext,
        tool_name: &'a str,
        arguments: Map<String, Value>,
    ) -> BoxMcpFuture<'a, Option<McpToolResult>> {
        self.calls
            .lock()
            .unwrap()
            .push((tool_name.to_string(), arguments.clone()));
        let caller = ctx.caller_session_id.clone();
        let tool = tool_name.to_string();
        Box::pin(async move {
            match tool.as_str() {
                TOOL_SET_COT_VISIBILITY => Some(McpToolResult::ok_json(&json!({
                    "ok": true,
                    "handledBy": "host_extension",
                    "tool": TOOL_SET_COT_VISIBILITY,
                    "callerSessionId": caller,
                    "visible": arguments.get("visible").cloned().unwrap_or(Value::Null),
                }))),
                TOOL_SET_UI_MODE => Some(McpToolResult::ok_json(&json!({
                    "ok": true,
                    "handledBy": "host_extension",
                    "tool": TOOL_SET_UI_MODE,
                    "mode": arguments.get("mode").cloned().unwrap_or(Value::Null),
                }))),
                "host_capture_preview" => Some(McpToolResult {
                    is_error: false,
                    content: vec![
                        McpContentBlock::Text {
                            text: json!({"ok": true, "captured": true}).to_string(),
                        },
                        McpContentBlock::Image {
                            data: "AAAA".to_string(),
                            mime_type: "image/jpeg".to_string(),
                        },
                    ],
                    status_code: Some(200),
                }),
                _ => None,
            }
        })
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

// -----------------------------------------------------------------------------
// Invariant 1: Documentation Completeness
// -----------------------------------------------------------------------------

#[test]
fn invariant_documentation_completeness_for_instructions_tools_and_parameters() {
    let cfg = McpProtocolConfig::default();
    let instructions = build_initialize_instructions(&cfg);
    assert!(
        !instructions.trim().is_empty(),
        "initialize.instructions must be non-empty"
    );

    // Verify at least 3 valid JSON call examples exist inside `initialize.instructions`.
    let parsed_examples = instructions
        .lines()
        .map(str::trim)
        .filter(|l| l.starts_with('{') && l.ends_with('}'))
        .inspect(|trimmed| {
            let parsed: Value = serde_json::from_str(trimmed).unwrap_or_else(|err| {
                panic!("invalid JSON example in initialize.instructions: {trimmed} ({err})")
            });
            assert!(parsed.is_object());
        })
        .count();
    assert!(
        parsed_examples >= 3,
        "initialize.instructions must embed at least 3 valid JSON examples, found {parsed_examples}"
    );

    // Every core tool and standard extension tool + EVERY parameter MUST carry a non-empty
    // description and valid object inputSchema.
    let core_tools = build_core_tool_definitions(&cfg);
    assert_eq!(
        core_tools.len(),
        CORE_TOOL_NAMES.len(),
        "core tool count drifted from CORE_TOOL_NAMES"
    );

    let mut all_tools = core_tools;
    all_tools.extend(standard_extension_tool_catalog().into_values());
    for tool in &all_tools {
        assert!(!tool.name.trim().is_empty(), "tool name must not be empty");
        assert!(
            !tool.description.trim().is_empty(),
            "tool `{}` description must not be empty",
            tool.name
        );
        let schema = tool
            .input_schema
            .as_object()
            .unwrap_or_else(|| panic!("tool `{}` inputSchema must be a JSON object", tool.name));
        assert_eq!(
            schema.get("type").and_then(Value::as_str),
            Some("object"),
            "tool `{}` inputSchema.type must be \"object\"",
            tool.name
        );
        let props = schema
            .get("properties")
            .and_then(Value::as_object)
            .unwrap_or_else(|| panic!("tool `{}` inputSchema must declare properties", tool.name));
        for (prop_name, prop_schema) in props {
            assert!(
                prop_schema
                    .get("description")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.trim().is_empty()),
                "tool `{}` parameter `{}` must have a non-empty description",
                tool.name,
                prop_name
            );
        }
    }
}

// -----------------------------------------------------------------------------
// Invariant 2: Strict Parameter Symmetry & Permission Inheritance
// -----------------------------------------------------------------------------

#[test]
// Legacy contract test complexity (26/25); split during follow-up refactor.
#[allow(clippy::cognitive_complexity)]
fn invariant_session_creation_parameter_symmetry_and_permission_inheritance() {
    let cfg = McpProtocolConfig::default();
    let tools = build_core_tool_definitions(&cfg);

    let create_tool = tools
        .iter()
        .find(|t| t.name == "polyglot_create_session")
        .expect("polyglot_create_session");
    let send_tool = tools
        .iter()
        .find(|t| t.name == "polyglot_send_to_session")
        .expect("polyglot_send_to_session");

    let create_props = create_tool.input_schema["properties"].as_object().unwrap();
    let send_props = send_tool.input_schema["properties"].as_object().unwrap();

    let expected_shared: BTreeSet<&str> = SHARED_SESSION_CREATION_PARAMS.iter().copied().collect();
    assert_eq!(
        expected_shared,
        BTreeSet::from([
            "bypassPermissions",
            "agentId",
            "workspacePath",
            "projectId",
            "nodeId",
            "title",
        ]),
        "SHARED_SESSION_CREATION_PARAMS must cover all six required session-creation parameters"
    );

    for param in SHARED_SESSION_CREATION_PARAMS {
        let create_schema = create_props.get(*param).unwrap_or_else(|| {
            panic!("polyglot_create_session missing shared creation parameter `{param}`")
        });
        let send_schema = send_props.get(*param).unwrap_or_else(|| {
            panic!("polyglot_send_to_session missing shared creation parameter `{param}`")
        });
        assert_eq!(
            create_schema.get("type"),
            send_schema.get("type"),
            "shared parameter `{param}` type mismatch between polyglot_create_session and polyglot_send_to_session"
        );
        assert!(
            create_schema["description"]
                .as_str()
                .is_some_and(|d| !d.trim().is_empty()),
            "polyglot_create_session.{param} missing description"
        );
        assert!(
            send_schema["description"]
                .as_str()
                .is_some_and(|d| !d.trim().is_empty()),
            "polyglot_send_to_session.{param} missing description"
        );
    }

    // Verify deterministic inheritance & no-escalation truth table.
    assert_eq!(
        resolve_implicit_bypass_permissions(Some(true), Some(false)),
        Err(BypassPermissionEscalationError)
    );
    assert_eq!(
        resolve_implicit_bypass_permissions(Some(true), Some(true)),
        Ok(true)
    );
    assert_eq!(
        resolve_implicit_bypass_permissions(Some(true), None),
        Ok(true)
    );
    assert_eq!(
        resolve_implicit_bypass_permissions(Some(false), Some(true)),
        Ok(false)
    );
    assert_eq!(
        resolve_implicit_bypass_permissions(Some(false), None),
        Ok(false)
    );
    assert_eq!(
        resolve_implicit_bypass_permissions(None, Some(true)),
        Ok(true)
    );
    assert_eq!(
        resolve_implicit_bypass_permissions(None, Some(false)),
        Ok(false)
    );
    assert_eq!(resolve_implicit_bypass_permissions(None, None), Ok(false));
    assert_eq!(
        resolve_session_bypass_permissions(Some(true), None, true, true),
        Err(BypassPermissionEscalationError)
    );
    assert_eq!(
        resolve_session_bypass_permissions(None, Some(true), true, false),
        Ok(false)
    );

    // Verify Hub Protocol v1 `SendToSessionRequest` wire roundtrip preserves `bypassPermissions`,
    // `mcpServers`, and `hookSubscriptions` AND conforms to `spec/hub-protocol-v1.schema.json`.
    let raw = json!({
        "callerSessionId": "sess_parent",
        "workspacePath": "/workspace/demo-app",
        "agentId": "agy",
        "title": "Child Worker",
        "bypassPermissions": true,
        "mcpServers": [{ "name": "polyglot_app", "url": "https://example.com/mcp" }],
        "hookSubscriptions": [{ "event": "before_prompt", "timeoutMs": 1500, "failurePolicy": "fail_open" }],
        "prompt": "Run checks",
        "waitForTurn": false
    });
    let parsed: SendToSessionRequest =
        serde_json::from_value(raw).expect("deserialize SendToSessionRequest");
    assert_eq!(parsed.bypass_permissions, Some(true));
    assert_eq!(parsed.mcp_servers.as_ref().map(Vec::len), Some(1));
    assert_eq!(parsed.hook_subscriptions.as_ref().map(Vec::len), Some(1));
    let reencoded = serde_json::to_value(&parsed).expect("serialize SendToSessionRequest");
    assert_eq!(reencoded["bypassPermissions"], true);
    assert_eq!(reencoded["mcpServers"][0]["name"], "polyglot_app");
    assert_eq!(reencoded["hookSubscriptions"][0]["event"], "before_prompt");

    let hub_schema: Value = serde_json::from_str(HUB_SCHEMA_RAW).expect("parse hub schema");
    let send_req_schema = &hub_schema["$defs"]["SendToSessionRequest"];
    let send_req_props = send_req_schema["properties"].as_object().unwrap();
    assert!(
        send_req_props.contains_key("bypassPermissions"),
        "spec/hub-protocol-v1.schema.json SendToSessionRequest must declare bypassPermissions"
    );
    for (k, _) in reencoded.as_object().unwrap() {
        assert!(
            send_req_props.contains_key(k),
            "serialized SendToSessionRequest key `{k}` is missing from hub-protocol-v1.schema.json"
        );
    }
    let send_result_codes = hub_schema["$defs"]["SendToSessionResult"]["properties"]["errorCode"]
        ["enum"]
        .as_array()
        .expect("SendToSessionResult.errorCode.enum");
    assert!(
        send_result_codes.contains(&json!("permission_escalation_denied")),
        "spec/hub-protocol-v1.schema.json SendToSessionResult.errorCode must include permission_escalation_denied"
    );
}

#[test]
fn registry_rejects_extension_collision_with_core_tools_and_duplicates() {
    let cfg = McpProtocolConfig::default();

    let colliding = McpToolDefinition {
        name: "polyglot_send_to_session".to_string(),
        description: "Illegal shadow of core tool.".to_string(),
        annotations: McpToolAnnotations::read_only(),
        input_schema: json!({"type": "object", "properties": {}}),
    };
    assert_eq!(
        McpToolRegistry::new(&cfg, vec![colliding]).unwrap_err(),
        McpRegistryError::CoreToolCollision("polyglot_send_to_session".to_string())
    );

    let legacy_alias_collision = McpToolDefinition {
        name: "polyglot_list_folders".to_string(),
        description: "Illegal shadow of legacy core alias.".to_string(),
        annotations: McpToolAnnotations::read_only(),
        input_schema: json!({"type": "object", "properties": {}}),
    };
    assert_eq!(
        McpToolRegistry::new(&cfg, vec![legacy_alias_collision]).unwrap_err(),
        McpRegistryError::CoreToolCollision("polyglot_list_folders".to_string())
    );

    let dup_a = cot_visibility_extension_tool();
    let dup_b = cot_visibility_extension_tool();
    assert_eq!(
        McpToolRegistry::new(&cfg, vec![dup_a, dup_b]).unwrap_err(),
        McpRegistryError::DuplicateExtensionTool(TOOL_SET_COT_VISIBILITY.to_string())
    );
}

// -----------------------------------------------------------------------------
// Invariant 3: End-to-End JSON-RPC 2.0 Protocol Behavior
// -----------------------------------------------------------------------------

#[tokio::test]
async fn jsonrpc_end_to_end_initialize_list_call_extensions_and_error_handling() {
    let core = Arc::new(RecordingCoreDelegate::default());
    let ext = Arc::new(TestHostExtensionBridge::new());
    let server = PolyglotMcpServer::with_extensions(
        McpProtocolConfig::default(),
        Arc::clone(&core) as Arc<dyn McpCoreDelegate>,
        Arc::clone(&ext) as Arc<dyn HostExtensionBridge>,
    )
    .expect("construct PolyglotMcpServer");

    let ctx = McpCallContext {
        local_node_id: Some("desktop-local".to_string()),
        caller_session_id: Some("sess_caller".to_string()),
        caller_branch_id: None,
        caller_bypass_permissions: Some(true),
        caller_read_only: false,
        delegation_chain: vec!["sess_root".to_string()],
    };

    // 1. initialize returns negotiated protocolVersion, serverInfo, and non-empty instructions.
    let init_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": { "protocolVersion": "2025-06-18" }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    assert!(init_resp.error.is_none());
    let init_result = init_resp.result.expect("initialize result");
    assert_eq!(init_result["protocolVersion"], "2025-06-18");
    assert_eq!(
        init_result["serverInfo"]["name"],
        POLYGLOT_APP_MCP_SERVER_NAME
    );
    assert_eq!(init_result["serverInfo"]["version"], "1.9.0-test");
    let instructions = init_result["instructions"].as_str().expect("instructions");
    assert!(instructions.contains("waitForTurn"));
    assert!(instructions.contains("Host extension note"));

    // 2. Notification without id returns NotificationAccepted (HTTP 202 semantics).
    let notif = server
        .handle_json_str(
            &json!({
                "jsonrpc": "2.0",
                "method": "notifications/initialized"
            })
            .to_string(),
            &ctx,
        )
        .await;
    assert_eq!(notif, McpDispatchOutcome::NotificationAccepted);

    // 3. ping succeeds.
    let ping_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({"jsonrpc": "2.0", "id": "p1", "method": "ping"}).to_string(),
                &ctx,
            )
            .await,
    );
    assert_eq!(ping_resp.result, Some(json!({})));

    // 4. tools/list advertises 18 core tools + 3 host extension tools.
    let list_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}).to_string(),
                &ctx,
            )
            .await,
    );
    let tools = list_resp.result.unwrap()["tools"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(tools.len(), CORE_TOOL_NAMES.len() + 3);
    assert!(tools.iter().any(|t| t["name"] == TOOL_SET_COT_VISIBILITY));
    assert!(tools.iter().any(|t| t["name"] == TOOL_SET_UI_MODE));
    assert!(tools.iter().any(|t| t["name"] == "host_capture_preview"));

    // 5. Core tool call: implicit creation in `polyglot_send_to_session` inherits caller's `bypassPermissions=true`
    //    and normalizes legacy `folderPath` -> `workspacePath`.
    let send_inherit_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_send_to_session",
                        "arguments": {
                            "folderPath": "/workspace/demo-app",
                            "prompt": "Run clippy asynchronously",
                            "waitForTurn": false
                        }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    assert!(send_inherit_resp.error.is_none());
    let send_res = send_inherit_resp.result.unwrap();
    assert_eq!(send_res["isError"], false);
    let recorded = core.take_invocations();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].1.tool_name, "polyglot_send_to_session");
    assert_eq!(recorded[0].1.route, McpTargetRoute::Local);
    assert_eq!(recorded[0].1.effective_bypass_permissions, Some(true));
    assert_eq!(
        recorded[0].1.arguments["workspacePath"],
        "/workspace/demo-app"
    );

    // 6. Core tool call: explicit `bypassPermissions: false` overrides caller inheritance, and
    //    remote `nodeId` classifies as `McpTargetRoute::RemoteNode`.
    let send_override_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_send_to_session",
                        "arguments": {
                            "nodeId": "node-cloud-01",
                            "workspacePath": "/workspace/demo-app",
                            "prompt": "Check status",
                            "bypassPermissions": false,
                            "waitForTurn": false
                        }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    assert_eq!(send_override_resp.result.unwrap()["isError"], false);
    let recorded = core.take_invocations();
    assert_eq!(recorded.len(), 1);
    assert_eq!(
        recorded[0].1.route,
        McpTargetRoute::RemoteNode {
            node_id: "node-cloud-01".to_string()
        }
    );
    assert_eq!(recorded[0].1.effective_bypass_permissions, Some(false));

    // 7. Cross-node `nodeId: "all"` on `polyglot_list_sessions` classifies as `AllNodes`.
    let all_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_list_sessions",
                        "arguments": { "nodeId": "all", "limit": 10 }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    assert_eq!(all_resp.result.unwrap()["isError"], false);
    assert_eq!(core.take_invocations()[0].1.route, McpTargetRoute::AllNodes);

    // 8. Legacy alias `polyglot_list_folders` resolves to canonical `polyglot_list_projects`.
    let alias_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 6,
                    "method": "tools/call",
                    "params": { "name": "polyglot_list_folders", "arguments": {} }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    assert_eq!(alias_resp.result.unwrap()["isError"], false);
    assert_eq!(
        core.take_invocations()[0].1.tool_name,
        "polyglot_list_projects"
    );

    // 9. Host extension callback passthrough (CoT toggle + multimodal screenshot extension).
    let cot_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 7,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_SET_COT_VISIBILITY,
                        "arguments": { "visible": false, "scope": "session" }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    let cot_body: Value = serde_json::from_str(
        cot_resp.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(cot_body["handledBy"], "host_extension");
    assert_eq!(cot_body["visible"], false);
    assert_eq!(cot_body["callerSessionId"], "sess_caller");

    let img_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 8,
                    "method": "tools/call",
                    "params": {
                        "name": "host_capture_preview",
                        "arguments": { "quality": 80 }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    let img_content = img_resp.result.unwrap()["content"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(img_content.len(), 2);
    assert_eq!(img_content[1]["type"], "image");
    assert_eq!(img_content[1]["mimeType"], "image/jpeg");
    assert_eq!(ext.take_calls().len(), 2);

    // 10. Protocol guardrails: self-dispatch & side-branch nested fanout are rejected cleanly.
    let self_dispatch_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 9,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_send_to_session",
                        "arguments": {
                            "sessionId": "sess_caller",
                            "prompt": "Ping myself"
                        }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    let self_res = self_dispatch_resp.result.unwrap();
    assert_eq!(self_res["isError"], true);
    let self_body: Value =
        serde_json::from_str(self_res["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(self_body["code"], "self_dispatch");
    assert!(core.take_invocations().is_empty());

    let branch_ctx = McpCallContext {
        caller_branch_id: Some("br_nested".to_string()),
        ..ctx.clone()
    };
    let nested_fanout_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 10,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_branch_fanout",
                        "arguments": {
                            "prompt": "Explore",
                            "targets": ["agy"]
                        }
                    }
                })
                .to_string(),
                &branch_ctx,
            )
            .await,
    );
    let fanout_res = nested_fanout_resp.result.unwrap();
    assert_eq!(fanout_res["isError"], true);
    let fanout_body: Value =
        serde_json::from_str(fanout_res["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(fanout_body["code"], "max_fanout_depth_exceeded");

    // 11. Unknown tool -> JSON-RPC -32602.
    let unknown_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 11,
                    "method": "tools/call",
                    "params": { "name": "polyglot_nonexistent_tool", "arguments": {} }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    assert_eq!(unknown_resp.error.unwrap().code, JSONRPC_INVALID_PARAMS);

    // 12. Invalid arguments validation -> JSON-RPC -32602 with field diagnostic.
    let missing_prompt = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 12,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_send_to_session",
                        "arguments": { "workspacePath": "/workspace/demo-app" }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    let err = missing_prompt.error.unwrap();
    assert_eq!(err.code, JSONRPC_INVALID_PARAMS);
    assert_eq!(err.data.unwrap()["field"], "prompt");

    let blank_prompt = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 13,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_send_to_session",
                        "arguments": { "prompt": "   " }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    assert_eq!(blank_prompt.error.unwrap().code, JSONRPC_INVALID_PARAMS);

    let bad_type = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 14,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_send_to_session",
                        "arguments": { "prompt": "hi", "bypassPermissions": "yes" }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    let bad_type_err = bad_type.error.unwrap();
    assert_eq!(bad_type_err.code, JSONRPC_INVALID_PARAMS);
    assert_eq!(bad_type_err.data.unwrap()["field"], "bypassPermissions");

    let out_of_range_timeout = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 15,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_send_to_session",
                        "arguments": { "prompt": "hi", "waitForTurn": true, "timeoutSec": 9999 }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    assert_eq!(
        out_of_range_timeout.error.unwrap().code,
        JSONRPC_INVALID_PARAMS
    );

    let bad_enum = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 16,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_SET_UI_MODE,
                        "arguments": { "mode": "unsupported_mode" }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    assert_eq!(bad_enum.error.unwrap().code, JSONRPC_INVALID_PARAMS);

    // 13. JSON-RPC framing errors: parse error (-32700), invalid request (-32600), unknown method (-32601).
    let parse_err = unwrap_response(server.handle_json_str("{not valid json", &ctx).await);
    assert_eq!(parse_err.error.unwrap().code, JSONRPC_PARSE_ERROR);

    let invalid_req = unwrap_response(server.handle_json_str("[1, 2, 3]", &ctx).await);
    assert_eq!(invalid_req.error.unwrap().code, JSONRPC_INVALID_REQUEST);

    let method_not_found = unwrap_response(
        server
            .handle_json_str(
                &json!({"jsonrpc": "2.0", "id": 17, "method": "resources/read"}).to_string(),
                &ctx,
            )
            .await,
    );
    assert_eq!(
        method_not_found.error.unwrap().code,
        JSONRPC_METHOD_NOT_FOUND
    );
}

#[tokio::test]
async fn headless_default_server_does_not_leak_client_ui_extension_tools() {
    let core = Arc::new(RecordingCoreDelegate::default());
    let server = PolyglotMcpServer::new(McpProtocolConfig::default(), core)
        .expect("construct headless PolyglotMcpServer");
    let ctx = McpCallContext::default();

    let list_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).to_string(),
                &ctx,
            )
            .await,
    );
    let tools = list_resp.result.unwrap()["tools"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(tools.len(), CORE_TOOL_NAMES.len());
    for ext_name in standard_extension_tool_catalog().keys() {
        assert!(
            !tools.iter().any(|t| t["name"] == ext_name.as_str()),
            "headless server must not leak opt-in standard extension `{ext_name}`"
        );
    }

    // Calling ANY unmounted standard extension (UI, taxonomy, or KB) on headless server returns -32602 Unknown tool.
    for (idx, ext_name) in standard_extension_tool_catalog().keys().enumerate() {
        let call_ext = unwrap_response(
            server
                .handle_json_str(
                    &json!({
                        "jsonrpc": "2.0",
                        "id": idx + 2,
                        "method": "tools/call",
                        "params": {
                            "name": ext_name,
                            "arguments": {}
                        }
                    })
                    .to_string(),
                    &ctx,
                )
                .await,
        );
        assert_eq!(
            call_ext.error.unwrap().code,
            JSONRPC_INVALID_PARAMS,
            "unmounted standard extension `{ext_name}` must fail with -32602 on headless server"
        );
    }
}

#[tokio::test]
async fn validation_enforces_numeric_bounds_null_additional_props_and_array_items() {
    let core = Arc::new(RecordingCoreDelegate::default());
    let server = PolyglotMcpServer::new(McpProtocolConfig::default(), core).expect("server");
    let ctx = McpCallContext::default();

    // Float-encoded integral numbers and u64 > i64::MAX must NOT bypass minimum/maximum.
    for bad_timeout in [
        json!(9999.0),
        json!(-1.0),
        json!(0.0),
        json!(1e20),
        json!(u64::MAX),
    ] {
        let resp = unwrap_response(
            server
                .handle_json_str(
                    &json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {
                            "name": "polyglot_send_to_session",
                            "arguments": {
                                "prompt": "probe",
                                "waitForTurn": true,
                                "timeoutSec": bad_timeout
                            }
                        }
                    })
                    .to_string(),
                    &ctx,
                )
                .await,
        );
        assert_eq!(
            resp.error.as_ref().map(|e| e.code),
            Some(JSONRPC_INVALID_PARAMS),
            "expected out-of-range timeoutSec={bad_timeout} to fail validation"
        );
    }

    // Float-encoded integral number within bounds passes cleanly.
    let ok_float = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_send_to_session",
                        "arguments": {
                            "prompt": "probe",
                            "waitForTurn": true,
                            "timeoutSec": 15.0
                        }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    assert!(ok_float.error.is_none());

    // additionalProperties: false must reject undeclared keys even when their value is null.
    let strict_schema = json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "ratio": { "type": "number", "minimum": 0.5, "maximum": 2.0 }
        }
    });
    let undeclared_null = json!({"sneaky": null}).as_object().unwrap().clone();
    assert!(validate_tool_arguments(&strict_schema, &undeclared_null).is_err());

    let low_number = json!({"ratio": 0.25}).as_object().unwrap().clone();
    assert!(validate_tool_arguments(&strict_schema, &low_number).is_err());

    let high_number = json!({"ratio": 2.5}).as_object().unwrap().clone();
    assert!(validate_tool_arguments(&strict_schema, &high_number).is_err());

    // polyglot_branch_fanout.targets rejects invalid item types and > maxItems (10).
    let bad_items_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_branch_fanout",
                        "arguments": {
                            "prompt": "Compare",
                            "targets": [123, null]
                        }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    assert_eq!(bad_items_resp.error.unwrap().code, JSONRPC_INVALID_PARAMS);

    let too_many_targets: Vec<String> = (0..11).map(|i| format!("agent-{i}")).collect();
    let max_items_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_branch_fanout",
                        "arguments": {
                            "prompt": "Compare",
                            "targets": too_many_targets
                        }
                    }
                })
                .to_string(),
                &ctx,
            )
            .await,
    );
    assert_eq!(max_items_resp.error.unwrap().code, JSONRPC_INVALID_PARAMS);
}

#[tokio::test]
async fn jsonrpc_rejects_malformed_objects_and_invalid_request_ids() {
    let core = Arc::new(RecordingCoreDelegate::default());
    let server = PolyglotMcpServer::new(McpProtocolConfig::default(), core).expect("server");
    let ctx = McpCallContext::default();

    for malformed in [
        json!({}),
        json!({"foo": "bar"}),
        json!({"jsonrpc": "1.0", "id": 1, "method": "ping"}),
        json!({"jsonrpc": "2.0", "method": 123}),
        json!({"jsonrpc": "2.0", "id": null, "method": "ping"}),
        json!({"jsonrpc": "2.0", "id": true, "method": "ping"}),
        json!({"jsonrpc": "2.0", "id": {}, "method": "ping"}),
    ] {
        let resp = unwrap_response(server.handle_value(malformed.clone(), &ctx).await);
        assert_eq!(
            resp.error.as_ref().map(|e| e.code),
            Some(JSONRPC_INVALID_REQUEST),
            "malformed frame must return -32600 Invalid Request: {malformed}"
        );
    }

    // Valid notification omits `id` and has `jsonrpc: "2.0"` + non-empty string `method`.
    assert_eq!(
        server
            .handle_value(
                json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
                &ctx
            )
            .await,
        McpDispatchOutcome::NotificationAccepted
    );
}

#[tokio::test]
async fn security_guards_enforce_no_escalation_delegation_chain_readonly_and_remote_bypass() {
    let core = Arc::new(RecordingCoreDelegate::default());
    let ext = Arc::new(TestHostExtensionBridge::new());
    let server = PolyglotMcpServer::with_extensions(
        McpProtocolConfig::default(),
        Arc::clone(&core) as Arc<dyn McpCoreDelegate>,
        Arc::clone(&ext) as Arc<dyn HostExtensionBridge>,
    )
    .expect("server");

    // 1. Non-bypass session caller CANNOT escalate via polyglot_send_to_session,
    //    polyglot_create_session, or polyglot_branch_fanout.
    let safe_ctx = McpCallContext {
        local_node_id: Some("desktop-local".to_string()),
        caller_session_id: Some("sess_safe".to_string()),
        caller_branch_id: None,
        caller_bypass_permissions: Some(false),
        caller_read_only: false,
        delegation_chain: Vec::new(),
    };

    for (id, name, arguments) in [
        (
            1,
            "polyglot_send_to_session",
            json!({"prompt": "Escape sandbox", "bypassPermissions": true}),
        ),
        (
            2,
            "polyglot_create_session",
            json!({"workspacePath": "/workspace/demo-app", "bypassPermissions": true}),
        ),
        (
            3,
            "polyglot_branch_fanout",
            json!({
                "prompt": "Escape via branch",
                "targets": [{"agentProfileId": "agy", "bypassPermissions": true}]
            }),
        ),
    ] {
        let resp = unwrap_response(
            server
                .handle_json_str(
                    &json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "method": "tools/call",
                        "params": { "name": name, "arguments": arguments }
                    })
                    .to_string(),
                    &safe_ctx,
                )
                .await,
        );
        let res = resp.result.unwrap();
        assert_eq!(
            res["isError"], true,
            "expected escalation denial for {name}"
        );
        let body: Value =
            serde_json::from_str(res["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(body["code"], "permission_escalation_denied");
    }
    assert!(core.take_invocations().is_empty());

    // 2. Delegation cycle detection & max_delegation_depth enforcement.
    let cycle_ctx = McpCallContext {
        local_node_id: None,
        caller_session_id: Some("sess_b".to_string()),
        caller_branch_id: None,
        caller_bypass_permissions: Some(true),
        caller_read_only: false,
        delegation_chain: vec!["sess_a".to_string()],
    };
    let cycle_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_send_to_session",
                        "arguments": { "sessionId": "sess_a", "prompt": "Loop back" }
                    }
                })
                .to_string(),
                &cycle_ctx,
            )
            .await,
    );
    let cycle_body: Value = serde_json::from_str(
        cycle_resp.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(cycle_body["code"], "cycle_detected");

    // Self-dispatch is blocked even when local_node_id is None and nodeId is provided.
    let self_remote_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_send_to_session",
                        "arguments": {
                            "nodeId": "node-cloud-01",
                            "sessionId": "sess_b",
                            "prompt": "Self loop"
                        }
                    }
                })
                .to_string(),
                &cycle_ctx,
            )
            .await,
    );
    let self_body: Value = serde_json::from_str(
        self_remote_resp.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(self_body["code"], "self_dispatch");

    let deep_ctx = McpCallContext {
        delegation_chain: vec![
            "s1".to_string(),
            "s2".to_string(),
            "s3".to_string(),
            "s4".to_string(),
            "s5".to_string(),
        ],
        ..cycle_ctx.clone()
    };
    let depth_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 6,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_send_to_session",
                        "arguments": { "prompt": "Too deep" }
                    }
                })
                .to_string(),
                &deep_ctx,
            )
            .await,
    );
    let depth_body: Value = serde_json::from_str(
        depth_resp.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(depth_body["code"], "max_depth_exceeded");

    // 3. Read-only side branch blocks mutating core & extension tools, while allowing read-only tools & branch_return.
    let ro_ctx = McpCallContext {
        local_node_id: Some("desktop-local".to_string()),
        caller_session_id: Some("sess_main".to_string()),
        caller_branch_id: Some("br_ro".to_string()),
        caller_bypass_permissions: Some(false),
        caller_read_only: true,
        delegation_chain: Vec::new(),
    };
    let ro_write_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 7,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_delete_session",
                        "arguments": { "id": null, "sessionId": "sess_victim" }
                    }
                })
                .to_string(),
                &ro_ctx,
            )
            .await,
    );
    let ro_body: Value = serde_json::from_str(
        ro_write_resp.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(ro_body["code"], "read_only_branch_write_denied");

    let ro_ext_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 8,
                    "method": "tools/call",
                    "params": {
                        "name": TOOL_SET_UI_MODE,
                        "arguments": { "mode": "room" }
                    }
                })
                .to_string(),
                &ro_ctx,
            )
            .await,
    );
    let ro_ext_body: Value = serde_json::from_str(
        ro_ext_resp.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(ro_ext_body["code"], "read_only_branch_write_denied");

    let ro_return_resp = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 9,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_branch_return",
                        "arguments": { "summary": "Read-only findings." }
                    }
                })
                .to_string(),
                &ro_ctx,
            )
            .await,
    );
    assert_eq!(ro_return_resp.result.unwrap()["isError"], false);
    assert_eq!(
        core.take_invocations()[0].1.tool_name,
        "polyglot_branch_return"
    );

    // 4. Remote polyglot_send_to_session materializes inherited bypassPermissions into arguments.
    let privileged_ctx = McpCallContext {
        local_node_id: Some("desktop-local".to_string()),
        caller_session_id: Some("sess_priv".to_string()),
        caller_branch_id: None,
        caller_bypass_permissions: Some(true),
        caller_read_only: false,
        delegation_chain: Vec::new(),
    };
    let remote_inherit = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 10,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_send_to_session",
                        "arguments": {
                            "nodeId": "node-cloud-01",
                            "workspacePath": "/workspace/demo-app",
                            "prompt": "Run checks remotely",
                            "waitForTurn": false
                        }
                    }
                })
                .to_string(),
                &privileged_ctx,
            )
            .await,
    );
    assert_eq!(remote_inherit.result.unwrap()["isError"], false);
    let inv = core.take_invocations().pop().unwrap().1;
    assert_eq!(inv.effective_bypass_permissions, Some(true));
    assert_eq!(inv.arguments.get("bypassPermissions"), Some(&json!(true)));

    // 5. Legacy `sessionId` alias works on `polyglot_delete_session` even when `id: null` is sent.
    let del_alias = unwrap_response(
        server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 11,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_delete_session",
                        "arguments": { "id": null, "sessionId": "sess_old" }
                    }
                })
                .to_string(),
                &privileged_ctx,
            )
            .await,
    );
    assert_eq!(del_alias.result.unwrap()["isError"], false);
    let del_inv = core.take_invocations().pop().unwrap().1;
    assert_eq!(del_inv.arguments.get("id"), Some(&json!("sess_old")));

    // 6. Setting branch_max_fanout_depth = 0 blocks mainline callers as well.
    let disabled_cfg = McpProtocolConfig {
        branch_max_fanout_depth: 0,
        ..McpProtocolConfig::default()
    };
    let disabled_server = PolyglotMcpServer::new(disabled_cfg, core).expect("disabled server");
    let disabled_resp = unwrap_response(
        disabled_server
            .handle_json_str(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 12,
                    "method": "tools/call",
                    "params": {
                        "name": "polyglot_branch_fanout",
                        "arguments": { "prompt": "Should block", "targets": ["agy"] }
                    }
                })
                .to_string(),
                &privileged_ctx,
            )
            .await,
    );
    let disabled_body: Value = serde_json::from_str(
        disabled_resp.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(disabled_body["code"], "max_fanout_depth_exceeded");
}

#[tokio::test]
async fn engine_send_to_session_inherits_overrides_and_blocks_escalation() {
    let manifest = load_provider_manifest_str(AGY_MANIFEST_YAML, "antigravity.yaml")
        .expect("parse antigravity manifest");
    let (factory, recorded_session_new_mcp) = InMemoryMockTransportFactory::new();
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-mcp-test".to_string(),
            node_name: "MCP Test Node".to_string(),
            manifests: vec![manifest],
            ..Default::default()
        },
        Arc::new(factory),
    )
    .await
    .expect("engine");

    let mut events = engine.subscribe_events();
    let parent_mcp = json!([{ "name": "polyglot_app", "url": "https://example.com/mcp" }]);
    let custom_mcp = json!([{ "name": "custom_tool", "url": "https://example.com/custom" }]);

    // 1. Create a parent session with `bypassPermissions: true`, `mcpServers`, and `hookSubscriptions`,
    //    plus a safe session with `false`.
    engine
        .handle_envelope(Envelope::new(
            "c1",
            "session.create",
            "2026-12-25T00:00:00Z",
            json!({
                "sessionId": "sess_parent_bypass",
                "workspacePath": "/workspace/demo-app",
                "agentId": "agy",
                "title": "Parent",
                "bypassPermissions": true,
                "mcpServers": parent_mcp,
                "hookSubscriptions": [
                    { "event": "before_prompt", "timeoutMs": 1500, "failurePolicy": "fail_open" }
                ]
            }),
        ))
        .await;
    engine
        .handle_envelope(Envelope::new(
            "c2",
            "session.create",
            "2026-12-25T00:00:00Z",
            json!({
                "sessionId": "sess_parent_safe",
                "workspacePath": "/workspace/demo-app",
                "agentId": "agy",
                "title": "Safe Parent",
                "bypassPermissions": false
            }),
        ))
        .await;

    // 2. Implicit child omitting `bypassPermissions`, `mcpServers`, and `hookSubscriptions` ->
    //    inherits ALL THREE from local parent `sess_parent_bypass`, falls back to default agent,
    //    and emits incremental node.inventory.
    engine
        .handle_envelope(Envelope::new(
            "s1",
            "orchestration.send_to_session",
            "2026-12-25T00:00:01Z",
            json!({
                "callerSessionId": "sess_parent_bypass",
                "workspacePath": "/workspace/demo-app",
                "agentId": "   ",
                "title": "Inherited Child",
                "prompt": "Check repo",
                "waitForTurn": false
            }),
        ))
        .await;

    // 3. Implicit child with explicit `bypassPermissions: false`, custom `mcpServers`, and empty
    //    `hookSubscriptions: []` -> overrides parent cleanly (no hook invocation, custom MCP).
    engine
        .handle_envelope(Envelope::new(
            "s2",
            "orchestration.send_to_session",
            "2026-12-25T00:00:02Z",
            json!({
                "callerSessionId": "sess_parent_bypass",
                "workspacePath": "/workspace/demo-app",
                "agentId": "agy",
                "title": "Restricted Child",
                "bypassPermissions": false,
                "mcpServers": custom_mcp,
                "hookSubscriptions": [],
                "prompt": "Check repo safely",
                "waitForTurn": false
            }),
        ))
        .await;

    // 4. Non-bypass parent attempting `bypassPermissions: true` -> rejected with permission_escalation_denied.
    engine
        .handle_envelope(Envelope::new(
            "s3",
            "orchestration.send_to_session",
            "2026-12-25T00:00:03Z",
            json!({
                "callerSessionId": "sess_parent_safe",
                "workspacePath": "/workspace/demo-app",
                "agentId": "agy",
                "title": "Escalated Child",
                "bypassPermissions": true,
                "prompt": "Try escalate",
                "waitForTurn": false
            }),
        ))
        .await;

    // 5. Cross-node remote caller (`callerNodeId != local node_id`) MUST NOT consult local sessions:
    //    (a) Remote materialized `bypassPermissions: true` succeeds despite local safe collision.
    engine
        .handle_envelope(Envelope::new(
            "s4",
            "orchestration.send_to_session",
            "2026-12-25T00:00:04Z",
            json!({
                "callerNodeId": "node-remote-peer",
                "callerSessionId": "sess_parent_safe",
                "workspacePath": "/workspace/demo-app",
                "agentId": "agy",
                "title": "Remote Materialized Bypass",
                "bypassPermissions": true,
                "prompt": "Run remotely with materialized bypass",
                "waitForTurn": false
            }),
        ))
        .await;

    //    (b) Remote caller omitting overrides defaults safely to `false`/empty MCP/empty hooks
    //        even though local `sess_parent_bypass` has all three configured.
    engine
        .handle_envelope(Envelope::new(
            "s5",
            "orchestration.send_to_session",
            "2026-12-25T00:00:05Z",
            json!({
                "callerNodeId": "node-remote-peer",
                "callerSessionId": "sess_parent_bypass",
                "workspacePath": "/workspace/demo-app",
                "agentId": "agy",
                "title": "Remote Omitted Bypass",
                "prompt": "Run remotely without bypass",
                "waitForTurn": false
            }),
        ))
        .await;

    let mut inherited_sid = None;
    let mut restricted_sid = None;
    let mut remote_bypass_sid = None;
    let mut remote_default_sid = None;
    let mut escalation_err_code = None;
    let mut saw_inventory_after_s1 = false;
    let mut hooked_sessions = BTreeSet::new();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while inherited_sid.is_none()
        || restricted_sid.is_none()
        || remote_bypass_sid.is_none()
        || remote_default_sid.is_none()
        || escalation_err_code.is_none()
        || hooked_sessions.is_empty()
        || recorded_session_new_mcp.lock().unwrap().len() < 4
    {
        let env = tokio::time::timeout_at(deadline, events.recv())
            .await
            .expect("timed out awaiting send_to_session events")
            .expect("engine event");
        if env.message_type == "host.hook.invoke" {
            let sid = env.payload["sessionId"].as_str().unwrap_or("").to_string();
            let inv_id = env.payload["invocationId"]
                .as_str()
                .unwrap_or("")
                .to_string();
            hooked_sessions.insert(sid.clone());
            engine
                .handle_envelope(Envelope::new(
                    format!("hr_{inv_id}"),
                    "host.hook.result",
                    "2026-12-25T00:00:05Z",
                    json!({
                        "invocationId": inv_id,
                        "sessionId": sid,
                        "action": "continue"
                    }),
                ))
                .await;
        }
        if env.message_type == "node.inventory" {
            if let Some(sessions) = env.payload["sessions"].as_array() {
                if sessions
                    .iter()
                    .any(|s| s["title"].as_str() == Some("Inherited Child"))
                {
                    saw_inventory_after_s1 = true;
                }
            }
        }
        if env.message_type == "ack" {
            match env.correlation_id.as_deref() {
                Some("s1") => {
                    inherited_sid = env.payload["detail"].as_str().map(ToString::to_string);
                }
                Some("s2") => {
                    restricted_sid = env.payload["detail"].as_str().map(ToString::to_string);
                }
                Some("s4") => {
                    remote_bypass_sid = env.payload["detail"].as_str().map(ToString::to_string);
                }
                Some("s5") => {
                    remote_default_sid = env.payload["detail"].as_str().map(ToString::to_string);
                }
                _ => {}
            }
        }
        if env.message_type == "error" && env.correlation_id.as_deref() == Some("s3") {
            escalation_err_code = env.payload["code"].as_str().map(ToString::to_string);
        }
    }

    assert!(
        saw_inventory_after_s1,
        "handle_send_to_session must emit incremental node.inventory when creating a session"
    );
    assert_eq!(
        escalation_err_code.as_deref(),
        Some("permission_escalation_denied")
    );

    let inherited_sid = inherited_sid.unwrap();
    let restricted_sid = restricted_sid.unwrap();
    let remote_bypass_sid = remote_bypass_sid.unwrap();
    let remote_default_sid = remote_default_sid.unwrap();

    // Verify hook inheritance: ONLY the inherited local child triggered `before_prompt`,
    // NOT the explicitly cleared `s2` nor remote colliding `s5`.
    assert!(
        hooked_sessions.contains(&inherited_sid),
        "inherited child must inherit parent's hook_subscriptions"
    );
    assert!(
        !hooked_sessions.contains(&restricted_sid),
        "explicit empty hookSubscriptions must override parent hooks"
    );
    assert!(
        !hooked_sessions.contains(&remote_default_sid),
        "remote caller must not inherit local parent hook_subscriptions"
    );

    // Verify MCP server inheritance & override on upstream `session/new` payloads.
    let mcp_calls = recorded_session_new_mcp.lock().unwrap().clone();
    assert!(
        mcp_calls.iter().any(|m| m == &parent_mcp),
        "inherited child must pass parent's mcpServers to upstream session/new: {mcp_calls:?}"
    );
    assert!(
        mcp_calls.iter().any(|m| m == &custom_mcp),
        "explicit mcpServers override must reach upstream session/new: {mcp_calls:?}"
    );
    assert_eq!(
        mcp_calls.iter().filter(|m| *m == &json!([])).count(),
        2,
        "remote children without explicit mcpServers must default to empty: {mcp_calls:?}"
    );

    // Subscribe to all created child sessions and assert `bypassPermissions`, `currentModeId`, and `agentId`.
    for (corr, sid) in [
        ("sub1", &inherited_sid),
        ("sub2", &restricted_sid),
        ("sub4", &remote_bypass_sid),
        ("sub5", &remote_default_sid),
    ] {
        engine
            .handle_envelope(Envelope::new(
                corr,
                "session.subscribe",
                "2026-12-25T00:00:06Z",
                json!({ "sessionId": sid }),
            ))
            .await;
    }

    let mut inherited_snapshot = None;
    let mut restricted_snapshot = None;
    let mut remote_bypass_snapshot = None;
    let mut remote_default_snapshot = None;
    while inherited_snapshot.is_none()
        || restricted_snapshot.is_none()
        || remote_bypass_snapshot.is_none()
        || remote_default_snapshot.is_none()
    {
        let env = events.recv().await.expect("snapshot event");
        if env.message_type == "session.snapshot" {
            let sid = env.payload["header"]["id"].as_str().unwrap_or("");
            if sid == inherited_sid {
                inherited_snapshot = Some(env.payload);
            } else if sid == restricted_sid {
                restricted_snapshot = Some(env.payload);
            } else if sid == remote_bypass_sid {
                remote_bypass_snapshot = Some(env.payload);
            } else if sid == remote_default_sid {
                remote_default_snapshot = Some(env.payload);
            }
        }
    }

    let inh = inherited_snapshot.unwrap();
    let res = restricted_snapshot.unwrap();
    let rem_bp = remote_bypass_snapshot.unwrap();
    let rem_def = remote_default_snapshot.unwrap();
    assert_eq!(inh["bypassPermissions"], true);
    assert_eq!(inh["header"]["currentModeId"], "bypass-permissions");
    assert_eq!(inh["header"]["agentId"], "agy");
    assert_eq!(inh["header"]["customTitle"], "Inherited Child");

    assert_eq!(res["bypassPermissions"], false);
    assert!(res["header"]["currentModeId"].is_null());

    assert_eq!(rem_bp["bypassPermissions"], true);
    assert_eq!(rem_bp["header"]["currentModeId"], "bypass-permissions");

    assert_eq!(rem_def["bypassPermissions"], false);
    assert!(rem_def["header"]["currentModeId"].is_null());

    engine.shutdown().await;
}
