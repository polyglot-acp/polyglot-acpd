//! C-ABI FFI boundary for embedding `acpd-core` into `polyglot-client` Desktop.
//!
//! Exposes the zero-IPC-hop Node/Hub Protocol v1 Engine (`acpd_engine_*`) over a single
//! embedded Tokio runtime: stateless-disk ACP runtime (3-tier cold resume via `session.hydrate`,
//! event-driven 16 ms coalesced deltas with instant TTFT, byte-bounded in-memory sync ring,
//! single-winner approvals, and Win32 Job Object / Unix process group isolation) matching
//! `acpd-daemon` 1:1.

#![deny(unsafe_op_in_unsafe_fn)]

use std::collections::VecDeque;
use std::ffi::{c_char, c_void, CStr, CString};
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use acpd_core::config::McpProtocolConfig;
use acpd_core::engine::{AcpdEngine, EngineConfig};
use acpd_core::hub::{EngineLaggedEvent, Envelope, NodeKind};
use acpd_core::mcp::{
    build_protocol_spec, is_disabling_reasoning_effort, normalize_core_arguments,
    resolve_canonical_core_tool_name, standard_extension_tool_catalog, validate_tool_arguments,
    McpProtocolSpec, McpToolRegistry, JSONRPC_INVALID_PARAMS, TOOL_SET_REASONING_EFFORT,
};
use acpd_core::process::resolve_executable;
use acpd_core::provider::{load_provider_manifest_str, ProviderManifest};
use acpd_core::HUB_PROTOCOL_VERSION;
use serde::{Deserialize, Serialize};
use tokio::runtime::Runtime;

/// Asynchronous event callback pushed from Rust worker tasks to the host (e.g. Dart
/// `NativeCallable.listener`).
///
/// Ownership rule: `event_json` is a freshly allocated UTF-8 C string that the receiver MUST
/// release by calling [`acpd_free_string`] once read.
pub type AcpdEventCallback = extern "C" fn(event_json: *mut c_char, user_data: *mut c_void);

#[derive(Clone, Copy)]
struct CallbackTarget {
    callback: AcpdEventCallback,
    user_data: usize,
}

impl CallbackTarget {
    fn invoke(self, json_text: String) {
        let ptr = into_c_string(json_text);
        (self.callback)(ptr, self.user_data as *mut c_void);
    }
}

struct EventSink {
    target: Mutex<Option<CallbackTarget>>,
    queue: Mutex<VecDeque<String>>,
    notify: Condvar,
}

impl EventSink {
    fn new(target: Option<CallbackTarget>) -> Arc<Self> {
        Arc::new(Self {
            target: Mutex::new(target),
            queue: Mutex::new(VecDeque::new()),
            notify: Condvar::new(),
        })
    }

    fn set_target(&self, target: Option<CallbackTarget>) {
        if let Ok(mut guard) = self.target.lock() {
            *guard = target;
        }
    }

    fn clear_target(&self) {
        self.set_target(None);
    }

    fn emit(&self, json_text: String) {
        let target = self.target.lock().ok().and_then(|g| *g);
        if let Some(cb) = target {
            cb.invoke(json_text);
            return;
        }
        if let Ok(mut q) = self.queue.lock() {
            if q.len() >= 2048 {
                q.pop_front();
            }
            q.push_back(json_text);
            self.notify.notify_one();
        }
    }

    fn poll(&self, timeout_ms: u32) -> Option<String> {
        let Ok(mut q) = self.queue.lock() else {
            return None;
        };
        if let Some(item) = q.pop_front() {
            return Some(item);
        }
        if timeout_ms == 0 {
            return None;
        }
        let (mut q, _) = self
            .notify
            .wait_timeout(q, Duration::from_millis(timeout_ms as u64))
            .ok()?;
        q.pop_front()
    }
}

/// Opaque handle representing an embedded `polyglot-acpd` Tokio runtime and Hub Protocol v1 engine.
pub struct AcpdHandle {
    pub protocol_version: u32,
    runtime: Runtime,
    engine: AcpdEngine,
    engine_sink: Arc<EventSink>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FfiEngineConfig {
    #[serde(default)]
    node_id: Option<String>,
    #[serde(default)]
    node_name: Option<String>,
    #[serde(default)]
    providers_dir: Option<String>,
    #[serde(default)]
    data_dir: Option<String>,
    #[serde(default)]
    manifests_yaml: Vec<String>,
    #[serde(default)]
    coalesce_window_ms: Option<u32>,
}

#[derive(Debug, Serialize)]
struct FfiOk {
    ok: bool,
}

#[derive(Debug, Serialize)]
struct FfiError<'a> {
    ok: bool,
    error: &'a str,
}

#[derive(Debug, Serialize)]
struct FfiManifestOk {
    ok: bool,
    manifest: ProviderManifest,
}

#[derive(Debug, Serialize)]
struct FfiExecutableOk {
    ok: bool,
    path: Option<String>,
}

#[derive(Debug, Serialize)]
struct FfiMcpSpecOk {
    ok: bool,
    spec: McpProtocolSpec,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct FfiMcpValidateOk {
    ok: bool,
    canonical_tool_name: String,
    is_core: bool,
    normalized_arguments: serde_json::Value,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct FfiMcpValidateErr<'a> {
    ok: bool,
    code: i64,
    error: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    field: Option<&'a str>,
}

fn into_c_string(s: String) -> *mut c_char {
    CString::new(s)
        .unwrap_or_else(|_| {
            CString::new(r#"{"ok":false,"error":"interior nul byte"}"#)
                .expect("static fallback has no nul byte")
        })
        .into_raw()
}

fn serialize_c_string<T: Serialize>(value: &T) -> *mut c_char {
    match serde_json::to_string(value) {
        Ok(encoded) => into_c_string(encoded),
        Err(err) => err_c_string(&err.to_string()),
    }
}

fn ok_c_string() -> *mut c_char {
    serialize_c_string(&FfiOk { ok: true })
}

fn err_c_string(message: &str) -> *mut c_char {
    serialize_c_string(&FfiError {
        ok: false,
        error: message,
    })
}

unsafe fn read_optional_c_str(ptr: *const c_char) -> Result<Option<String>, String> {
    if ptr.is_null() {
        return Ok(None);
    }
    let s = unsafe { CStr::from_ptr(ptr) }
        .to_str()
        .map_err(|e| format!("invalid UTF-8: {e}"))?;
    Ok(Some(s.to_string()))
}

fn create_handle_internal(cfg: FfiEngineConfig) -> Result<AcpdHandle, String> {
    create_handle_with_factory(cfg, None)
}

fn create_handle_with_factory(
    cfg: FfiEngineConfig,
    transport_factory: Option<Arc<dyn acpd_core::engine::AgentTransportFactory>>,
) -> Result<AcpdHandle, String> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(32)
        .thread_keep_alive(Duration::from_secs(3))
        .thread_name("acpd-ffi-rt")
        .enable_all()
        .build()
        .map_err(|e| format!("failed to build tokio runtime: {e}"))?;

    let mut manifests: Vec<ProviderManifest> = Vec::new();
    for (idx, yaml) in cfg.manifests_yaml.iter().enumerate() {
        let parsed = load_provider_manifest_str(yaml, &format!("<ffi-manifest-{idx}>"))
            .map_err(|e| e.to_string())?;
        manifests.push(parsed);
    }

    let _ = cfg.data_dir;
    let engine_config = EngineConfig {
        node_id: cfg.node_id.unwrap_or_else(|| "desktop-ffi".to_string()),
        node_name: cfg
            .node_name
            .unwrap_or_else(|| "Polyglot Desktop FFI".to_string()),
        node_kind: NodeKind::Desktop,
        providers_dir: cfg.providers_dir.map(PathBuf::from),
        manifests,
        coalesce_window_ms: cfg
            .coalesce_window_ms
            .unwrap_or(acpd_core::DEFAULT_DELTA_COALESCE_WINDOW_MS),
        ..EngineConfig::default()
    };

    let engine = runtime
        .block_on(async move {
            match transport_factory {
                Some(factory) => AcpdEngine::with_transport_factory(engine_config, factory).await,
                None => AcpdEngine::new(engine_config).await,
            }
        })
        .map_err(|e| e.to_string())?;

    let engine_sink = EventSink::new(None);
    let mut rx = engine.subscribe_events();
    let sink_for_task = Arc::clone(&engine_sink);
    let lagged_node_id = Some(engine.node_id().to_string());
    runtime.spawn(async move {
        loop {
            match rx.recv().await {
                Ok(env) => {
                    if let Ok(encoded) = serde_json::to_string(&env) {
                        sink_for_task.emit(encoded);
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                    let lagged = EngineLaggedEvent::into_envelope(skipped, lagged_node_id.clone());
                    if let Ok(encoded) = serde_json::to_string(&lagged) {
                        sink_for_task.emit(encoded);
                    }
                    continue;
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    Ok(AcpdHandle {
        protocol_version: HUB_PROTOCOL_VERSION,
        runtime,
        engine,
        engine_sink,
    })
}

/// Returns the supported Polyglot Node/Hub Protocol version (`1`).
#[no_mangle]
pub extern "C" fn acpd_protocol_version() -> u32 {
    HUB_PROTOCOL_VERSION
}

/// Allocates a new embedded [`AcpdHandle`] with default in-memory settings.
/// Caller owns the pointer and must release it via [`acpd_destroy`].
#[no_mangle]
pub extern "C" fn acpd_create() -> *mut AcpdHandle {
    match create_handle_internal(FfiEngineConfig::default()) {
        Ok(handle) => Box::into_raw(Box::new(handle)),
        Err(_) => std::ptr::null_mut(),
    }
}

/// Allocates a new embedded [`AcpdHandle`] configured via JSON (`FfiEngineConfig`).
/// Returns null if configuration or initialization fails.
///
/// # Safety
/// `config_json` must be null or a valid, null-terminated UTF-8 C string.
#[no_mangle]
pub unsafe extern "C" fn acpd_create_with_config(config_json: *const c_char) -> *mut AcpdHandle {
    let cfg = match unsafe { read_optional_c_str(config_json) } {
        Ok(Some(raw)) if !raw.trim().is_empty() => {
            match serde_json::from_str::<FfiEngineConfig>(&raw) {
                Ok(c) => c,
                Err(_) => return std::ptr::null_mut(),
            }
        }
        Ok(_) => FfiEngineConfig::default(),
        Err(_) => return std::ptr::null_mut(),
    };
    match create_handle_internal(cfg) {
        Ok(handle) => Box::into_raw(Box::new(handle)),
        Err(_) => std::ptr::null_mut(),
    }
}

/// Releases an [`AcpdHandle`] created by [`acpd_create`] or [`acpd_create_with_config`],
/// terminating all active child process trees and clearing all callbacks before returning.
///
/// # Safety
/// `handle` must be either null or a valid pointer previously returned by
/// [`acpd_create`] / [`acpd_create_with_config`] that has not already been destroyed.
#[no_mangle]
pub unsafe extern "C" fn acpd_destroy(handle: *mut AcpdHandle) {
    if handle.is_null() {
        return;
    }
    let handle = unsafe { Box::from_raw(handle) };
    let AcpdHandle {
        runtime,
        engine,
        engine_sink,
        ..
    } = *handle;
    engine_sink.clear_target();

    runtime.block_on(async move {
        engine.shutdown().await;
    });

    runtime.shutdown_timeout(Duration::from_secs(2));
}

/// Parses a YAML provider manifest string and returns a newly allocated UTF-8
/// JSON representation (`{"ok":true,"manifest":...}` or `{"ok":false,"error":...}`).
///
/// Caller must free the returned pointer using [`acpd_free_string`].
///
/// # Safety
/// `yaml` must be a valid, null-terminated UTF-8 C string pointer (or null).
#[no_mangle]
pub unsafe extern "C" fn acpd_parse_provider_manifest_json(yaml: *const c_char) -> *mut c_char {
    match unsafe { read_optional_c_str(yaml) } {
        Ok(Some(text)) => match load_provider_manifest_str(&text, "<ffi>") {
            Ok(manifest) => serialize_c_string(&FfiManifestOk { ok: true, manifest }),
            Err(err) => err_c_string(&err.to_string()),
        },
        Ok(None) => err_c_string("yaml pointer was null"),
        Err(err) => err_c_string(&err),
    }
}

/// Resolves an executable path using Rust `acpd-core` PATH + fallback-template rules.
/// Returns `{"ok":true,"path":"..."}` or `{"ok":true,"path":null}`.
///
/// # Safety
/// `command` and `fallbacks_json` must be null or valid null-terminated UTF-8 C strings.
#[no_mangle]
pub unsafe extern "C" fn acpd_resolve_executable_json(
    command: *const c_char,
    fallbacks_json: *const c_char,
) -> *mut c_char {
    let cmd = match unsafe { read_optional_c_str(command) } {
        Ok(Some(c)) => c,
        Ok(None) => return err_c_string("command was null"),
        Err(err) => return err_c_string(&err),
    };
    let fallbacks: Vec<String> = match unsafe { read_optional_c_str(fallbacks_json) } {
        Ok(Some(raw)) if !raw.trim().is_empty() => serde_json::from_str(&raw).unwrap_or_default(),
        _ => Vec::new(),
    };
    let resolved =
        resolve_executable(&cmd, &fallbacks, None).map(|p| p.to_string_lossy().to_string());
    serialize_c_string(&FfiExecutableOk {
        ok: true,
        path: resolved,
    })
}

// ---------------------------------------------------------------------------
// Node/Hub Protocol v1 Engine (`acpd_engine_*`)
// ---------------------------------------------------------------------------

/// Installs or clears the zero-polling push callback for outgoing Hub Protocol v1 envelopes
/// emitted by the embedded [`AcpdEngine`].
///
/// # Safety
/// `handle` must be valid. If `callback` is `Some`, it must remain valid until cleared or
/// [`acpd_destroy`] completes.
#[no_mangle]
pub unsafe extern "C" fn acpd_engine_set_event_callback(
    handle: *mut AcpdHandle,
    callback: Option<AcpdEventCallback>,
    user_data: *mut c_void,
) -> *mut c_char {
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return err_c_string("handle was null");
    };
    handle
        .engine_sink
        .set_target(callback.map(|cb| CallbackTarget {
            callback: cb,
            user_data: user_data as usize,
        }));
    ok_c_string()
}

/// Returns the embedded engine's `node.register` Hub Protocol v1 envelope JSON.
///
/// # Safety
/// `handle` must be null or a valid [`AcpdHandle`] pointer.
#[no_mangle]
pub unsafe extern "C" fn acpd_engine_register_json(handle: *mut AcpdHandle) -> *mut c_char {
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return err_c_string("handle was null");
    };
    let env = handle
        .runtime
        .block_on(handle.engine.build_node_register_envelope());
    serialize_c_string(&env)
}

/// Returns the embedded engine's current `node.inventory` Hub Protocol v1 envelope JSON.
///
/// # Safety
/// `handle` must be null or a valid [`AcpdHandle`] pointer.
#[no_mangle]
pub unsafe extern "C" fn acpd_engine_inventory_json(handle: *mut AcpdHandle) -> *mut c_char {
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return err_c_string("handle was null");
    };
    let env = handle
        .runtime
        .block_on(handle.engine.build_node_inventory_envelope());
    serialize_c_string(&env)
}

/// Submits a Polyglot Node/Hub Protocol v1 [`Envelope`] JSON string into the embedded [`AcpdEngine`].
///
/// # Safety
/// `handle` must be valid; `envelope_json` must be a valid null-terminated UTF-8 C string.
#[no_mangle]
pub unsafe extern "C" fn acpd_engine_send_envelope(
    handle: *mut AcpdHandle,
    envelope_json: *const c_char,
) -> *mut c_char {
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return err_c_string("handle was null");
    };
    let raw = match unsafe { read_optional_c_str(envelope_json) } {
        Ok(Some(s)) => s,
        Ok(None) => return err_c_string("envelope_json was null"),
        Err(e) => return err_c_string(&e),
    };
    let env: Envelope = match serde_json::from_str(&raw) {
        Ok(e) => e,
        Err(e) => return err_c_string(&format!("invalid envelope: {e}")),
    };
    let engine = handle.engine.clone();
    handle.runtime.spawn(async move {
        engine.handle_envelope(env).await;
    });
    ok_c_string()
}

/// Polls the next queued outgoing Hub Protocol v1 [`Envelope`] JSON from the embedded engine
/// when no push callback is installed. Returns null on timeout.
///
/// # Safety
/// `handle` must be null or a valid [`AcpdHandle`] pointer.
#[no_mangle]
pub unsafe extern "C" fn acpd_engine_poll_event(
    handle: *mut AcpdHandle,
    timeout_ms: u32,
) -> *mut c_char {
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return std::ptr::null_mut();
    };
    match handle.engine_sink.poll(timeout_ms) {
        Some(ev) => into_c_string(ev),
        None => std::ptr::null_mut(),
    }
}

/// Returns the canonical `polyglot_app` and `polyglot_plan` MCP protocol specification
/// (`initialize.instructions`, default protocol version, 19 core tool schemas, opt-in standard
/// host extension schemas, independent `planServer` spec, and standard plan/branch instructions)
/// as a freshly allocated UTF-8 JSON string (`ADR 0005`, `PLG-77`).
///
/// Upstream callers: Desktop (`polyglot/app`) and Mobile (`polyglot-mobile`) FFI bridges.
/// Downstream callees: `acpd_core::mcp::build_protocol_spec`.
///
/// Caller must free the returned pointer using [`acpd_free_string`].
#[no_mangle]
pub extern "C" fn acpd_mcp_protocol_spec_json() -> *mut c_char {
    let spec = build_protocol_spec(&McpProtocolConfig::default());
    serialize_c_string(&FfiMcpSpecOk { ok: true, spec })
}

/// Validates and canonicalizes a core `polyglot_app` MCP `tools/call` invocation against the Rust
/// Single Source of Truth schema registry (`ADR 0005`).
///
/// Validates core orchestration tools only (strictly enforcing opt-in host extension isolation so
/// unmounted Desktop/Mobile UI extensions are rejected). To validate opt-in standard host
/// extensions, call [`acpd_mcp_validate_tool_call_with_extensions_json`].
///
/// Returns `{"ok":true,"canonicalToolName":...,"isCore":...,"normalizedArguments":...}` on
/// success or `{"ok":false,"code":-32602,"error":...,"field":...}` on validation failure.
///
/// Upstream callers: Desktop (`polyglot/app`), Mobile (`polyglot-mobile`), and headless FFI hosts.
/// Downstream callees: `acpd_core::mcp::{McpToolRegistry, resolve_canonical_core_tool_name,
/// normalize_core_arguments, validate_tool_arguments}`.
///
/// Caller must free the returned pointer using [`acpd_free_string`].
///
/// # Safety
/// `tool_name` and `args_json` must be null or valid null-terminated UTF-8 C strings.
#[no_mangle]
pub unsafe extern "C" fn acpd_mcp_validate_tool_call_json(
    tool_name: *const c_char,
    args_json: *const c_char,
) -> *mut c_char {
    unsafe {
        acpd_mcp_validate_tool_call_with_extensions_json(tool_name, args_json, std::ptr::null())
    }
}

/// Validates and canonicalizes a `polyglot_app` MCP `tools/call` invocation against the 19 core
/// tools plus an explicit host-selected list of opt-in standard extension tool names (`ADR 0005`, `PLG-77`).
///
/// `enabled_extensions_json` may be null/empty (core tools only) or a JSON string array naming
/// standard extensions mounted by the host (e.g. `["polyglot_set_cot_visibility"]`).
///
/// Returns `{"ok":true,"canonicalToolName":...,"isCore":...,"normalizedArguments":...}` on
/// success or `{"ok":false,"code":-32602,"error":...,"field":...}` on any validation or UTF-8 failure.
///
/// Upstream callers: Desktop (`polyglot/app`) and Mobile (`polyglot-mobile`) FFI bridges.
/// Downstream callees: `acpd_core::mcp::{McpToolRegistry, standard_extension_tool_catalog,
/// resolve_canonical_core_tool_name, normalize_core_arguments, validate_tool_arguments}`.
///
/// Caller must free the returned pointer using [`acpd_free_string`].
///
/// # Safety
/// `tool_name`, `args_json`, and `enabled_extensions_json` must be null or valid null-terminated
/// UTF-8 C strings.
#[no_mangle]
pub unsafe extern "C" fn acpd_mcp_validate_tool_call_with_extensions_json(
    tool_name: *const c_char,
    args_json: *const c_char,
    enabled_extensions_json: *const c_char,
) -> *mut c_char {
    use std::collections::BTreeMap;
    use std::sync::OnceLock;

    static CORE_REGISTRY: OnceLock<McpToolRegistry> = OnceLock::new();
    static STANDARD_EXTENSIONS: OnceLock<BTreeMap<String, acpd_core::mcp::McpToolDefinition>> =
        OnceLock::new();

    let raw_name = match unsafe { read_optional_c_str(tool_name) } {
        Ok(Some(name)) if !name.trim().is_empty() => name.trim().to_string(),
        Ok(_) => {
            return serialize_c_string(&FfiMcpValidateErr {
                ok: false,
                code: JSONRPC_INVALID_PARAMS,
                error: "tool_name must be a non-empty string",
                field: Some("name"),
            })
        }
        Err(err) => {
            return serialize_c_string(&FfiMcpValidateErr {
                ok: false,
                code: JSONRPC_INVALID_PARAMS,
                error: &err,
                field: Some("name"),
            })
        }
    };

    let mut args_map = match unsafe { read_optional_c_str(args_json) } {
        Ok(Some(raw)) if !raw.trim().is_empty() => {
            match serde_json::from_str::<serde_json::Value>(&raw) {
                Ok(serde_json::Value::Object(map)) => map,
                Ok(serde_json::Value::Null) => serde_json::Map::new(),
                Ok(_) => {
                    return serialize_c_string(&FfiMcpValidateErr {
                        ok: false,
                        code: JSONRPC_INVALID_PARAMS,
                        error: "arguments must be a JSON object",
                        field: Some("arguments"),
                    })
                }
                Err(err) => {
                    let msg = format!("invalid arguments JSON: {err}");
                    return serialize_c_string(&FfiMcpValidateErr {
                        ok: false,
                        code: JSONRPC_INVALID_PARAMS,
                        error: &msg,
                        field: Some("arguments"),
                    });
                }
            }
        }
        Ok(_) => serde_json::Map::new(),
        Err(err) => {
            return serialize_c_string(&FfiMcpValidateErr {
                ok: false,
                code: JSONRPC_INVALID_PARAMS,
                error: &err,
                field: Some("arguments"),
            })
        }
    };

    let enabled_extensions: Vec<String> =
        match unsafe { read_optional_c_str(enabled_extensions_json) } {
            Ok(Some(raw)) if !raw.trim().is_empty() => {
                match serde_json::from_str::<Vec<String>>(&raw) {
                    Ok(list) => list,
                    Err(err) => {
                        let msg = format!("invalid enabled_extensions_json: {err}");
                        return serialize_c_string(&FfiMcpValidateErr {
                            ok: false,
                            code: JSONRPC_INVALID_PARAMS,
                            error: &msg,
                            field: Some("enabledExtensions"),
                        });
                    }
                }
            }
            Ok(_) => Vec::new(),
            Err(err) => {
                return serialize_c_string(&FfiMcpValidateErr {
                    ok: false,
                    code: JSONRPC_INVALID_PARAMS,
                    error: &err,
                    field: Some("enabledExtensions"),
                })
            }
        };

    let registry = CORE_REGISTRY.get_or_init(|| {
        McpToolRegistry::new(&McpProtocolConfig::default(), Vec::new())
            .expect("canonical core MCP tool registry is always valid")
    });

    if let Some(canonical) = resolve_canonical_core_tool_name(&raw_name) {
        normalize_core_arguments(canonical, &mut args_map);
        let Some(def) = registry.lookup_core(canonical) else {
            return serialize_c_string(&FfiMcpValidateErr {
                ok: false,
                code: JSONRPC_INVALID_PARAMS,
                error: "missing canonical core tool definition",
                field: Some("name"),
            });
        };
        if let Err(err) = validate_tool_arguments(&def.input_schema, &args_map) {
            let msg = format!("Invalid arguments for \"{canonical}\": {err}");
            return serialize_c_string(&FfiMcpValidateErr {
                ok: false,
                code: JSONRPC_INVALID_PARAMS,
                error: &msg,
                field: Some(&err.field),
            });
        }
        if canonical == TOOL_SET_REASONING_EFFORT {
            if let Some(effort) = args_map.get("effort").and_then(serde_json::Value::as_str) {
                if is_disabling_reasoning_effort(effort) {
                    let msg = format!(
                        "Invalid arguments for \"{canonical}\": disabling reasoning effort (\"{effort}\") is not allowed"
                    );
                    return serialize_c_string(&FfiMcpValidateErr {
                        ok: false,
                        code: JSONRPC_INVALID_PARAMS,
                        error: &msg,
                        field: Some("effort"),
                    });
                }
            }
        }
        return serialize_c_string(&FfiMcpValidateOk {
            ok: true,
            canonical_tool_name: canonical.to_string(),
            is_core: true,
            normalized_arguments: serde_json::Value::Object(args_map),
        });
    }

    if enabled_extensions
        .iter()
        .any(|name| name.trim() == raw_name)
    {
        let catalog = STANDARD_EXTENSIONS.get_or_init(standard_extension_tool_catalog);
        if let Some(ext_def) = catalog.get(&raw_name) {
            if let Err(err) = validate_tool_arguments(&ext_def.input_schema, &args_map) {
                let msg = format!("Invalid arguments for \"{}\": {err}", ext_def.name);
                return serialize_c_string(&FfiMcpValidateErr {
                    ok: false,
                    code: JSONRPC_INVALID_PARAMS,
                    error: &msg,
                    field: Some(&err.field),
                });
            }
            return serialize_c_string(&FfiMcpValidateOk {
                ok: true,
                canonical_tool_name: ext_def.name.clone(),
                is_core: false,
                normalized_arguments: serde_json::Value::Object(args_map),
            });
        }
    }

    let msg = format!("Unknown tool: {raw_name}");
    serialize_c_string(&FfiMcpValidateErr {
        ok: false,
        code: JSONRPC_INVALID_PARAMS,
        error: &msg,
        field: Some("name"),
    })
}

/// Frees a UTF-8 C string previously allocated by an `acpd_*` FFI call or pushed to an
/// [`AcpdEventCallback`].
///
/// # Safety
/// `ptr` must be either null or a pointer returned by an `acpd_*` function
/// documented as freeing via `acpd_free_string`.
#[no_mangle]
pub unsafe extern "C" fn acpd_free_string(ptr: *mut c_char) {
    if !ptr.is_null() {
        drop(unsafe { CString::from_raw(ptr) });
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::{CStr, CString};

    use serde_json::{json, Value};

    use super::*;

    #[test]
    fn lagged_envelope_uses_standard_hub_protocol_v1_shape() {
        let env = EngineLaggedEvent::into_envelope(7, Some("ffi-node-1".to_string()));
        let encoded = serde_json::to_value(&env).expect("serialize lagged envelope");
        assert_eq!(encoded["version"], 1);
        assert!(encoded.get("v").is_none());
        assert_eq!(encoded["type"], "engine.lagged");
        assert_eq!(encoded["nodeId"], "ffi-node-1");
        assert!(encoded["id"].as_str().is_some_and(|s| !s.is_empty()));
        assert!(encoded["timestamp"].as_str().is_some_and(|s| !s.is_empty()));
        assert_eq!(encoded["payload"]["skipped"], 7);
    }

    unsafe fn take_c_string(ptr: *mut c_char) -> String {
        assert!(!ptr.is_null());
        let s = unsafe { CStr::from_ptr(ptr) }
            .to_str()
            .expect("valid UTF-8")
            .to_string();
        unsafe { acpd_free_string(ptr) };
        s
    }

    #[test]
    fn handle_lifecycle_and_version() {
        assert_eq!(acpd_protocol_version(), 1);
        let handle = acpd_create();
        assert!(!handle.is_null());
        unsafe { acpd_destroy(handle) };
    }

    #[test]
    fn parses_yaml_manifest_over_c_abi() {
        let yaml = include_str!("../../../spec/providers/antigravity.yaml");
        let input = CString::new(yaml).expect("valid CString");
        let json_str = unsafe { take_c_string(acpd_parse_provider_manifest_json(input.as_ptr())) };
        let parsed: Value = serde_json::from_str(&json_str).expect("valid JSON");
        assert_eq!(parsed["ok"], true);
        assert_eq!(parsed["manifest"]["id"], "agy");
    }

    #[test]
    fn engine_surface_creates_and_subscribes_session_over_c_abi() {
        let yaml = include_str!("../../../spec/providers/antigravity.yaml");
        let cfg = CString::new(
            json!({
                "nodeId": "ffi-desktop-1",
                "nodeName": "Desktop FFI Test",
                "manifestsYaml": [yaml]
            })
            .to_string(),
        )
        .unwrap();
        let handle = unsafe { acpd_create_with_config(cfg.as_ptr()) };
        assert!(!handle.is_null());

        let reg_str = unsafe { take_c_string(acpd_engine_register_json(handle)) };
        let reg: Value = serde_json::from_str(&reg_str).unwrap();
        assert_eq!(reg["type"], "node.register");
        assert_eq!(reg["payload"]["nodeId"], "ffi-desktop-1");
        assert_eq!(reg["payload"]["kind"], "desktop");

        let create_env = CString::new(
            json!({
                "version": 1,
                "id": "ffi-create-1",
                "type": "session.create",
                "timestamp": "2026-12-11T00:00:00Z",
                "payload": { "workspacePath": "/repo", "agentId": "agy", "title": "FFI Session" }
            })
            .to_string(),
        )
        .unwrap();
        let send_ack =
            unsafe { take_c_string(acpd_engine_send_envelope(handle, create_env.as_ptr())) };
        assert_eq!(
            serde_json::from_str::<Value>(&send_ack).unwrap()["ok"],
            true
        );

        let mut created_session_id = None;
        for _ in 0..5 {
            let ptr = unsafe { acpd_engine_poll_event(handle, 2000) };
            assert!(!ptr.is_null());
            let ev_str = unsafe { take_c_string(ptr) };
            let ev: Value = serde_json::from_str(&ev_str).unwrap();
            if ev["type"] == "ack" && ev["correlationId"] == "ffi-create-1" {
                created_session_id = ev["payload"]["session"]["id"]
                    .as_str()
                    .map(ToString::to_string);
                break;
            }
        }
        assert!(created_session_id.is_some());

        unsafe { acpd_destroy(handle) };
    }

    #[test]
    fn exports_mcp_protocol_spec_and_validates_tool_calls_over_c_abi() {
        let spec_str = unsafe { take_c_string(acpd_mcp_protocol_spec_json()) };
        let spec: Value = serde_json::from_str(&spec_str).expect("valid MCP spec JSON");
        assert_eq!(spec["ok"], true);
        assert_eq!(spec["spec"]["serverName"], "polyglot_app");
        assert!(spec["spec"]["instructions"]
            .as_str()
            .is_some_and(|s| s.contains("waitForTurn") && s.contains("bypassPermissions")));
        assert_eq!(spec["spec"]["coreTools"].as_array().unwrap().len(), 19);

        let tool_name = CString::new("polyglot_send_to_session").unwrap();
        let valid_args = CString::new(
            json!({
                "prompt": "Run tests",
                "folderPath": "/workspace/demo-app",
                "bypassPermissions": true,
                "waitForTurn": false
            })
            .to_string(),
        )
        .unwrap();
        let ok_str = unsafe {
            take_c_string(acpd_mcp_validate_tool_call_json(
                tool_name.as_ptr(),
                valid_args.as_ptr(),
            ))
        };
        let ok_val: Value = serde_json::from_str(&ok_str).unwrap();
        assert_eq!(ok_val["ok"], true);
        assert_eq!(ok_val["canonicalToolName"], "polyglot_send_to_session");
        assert_eq!(
            ok_val["normalizedArguments"]["workspacePath"],
            "/workspace/demo-app"
        );

        let bad_args = CString::new(json!({ "waitForTurn": "yes" }).to_string()).unwrap();
        let err_str = unsafe {
            take_c_string(acpd_mcp_validate_tool_call_json(
                tool_name.as_ptr(),
                bad_args.as_ptr(),
            ))
        };
        let err_val: Value = serde_json::from_str(&err_str).unwrap();
        assert_eq!(err_val["ok"], false);
        assert_eq!(err_val["code"], -32602);

        // Core-only validator MUST reject unmounted UI extensions (opt-in isolation).
        let ui_tool = CString::new("polyglot_set_ui_mode").unwrap();
        let ui_args = CString::new(json!({ "mode": "room" }).to_string()).unwrap();
        let unmounted_str = unsafe {
            take_c_string(acpd_mcp_validate_tool_call_json(
                ui_tool.as_ptr(),
                ui_args.as_ptr(),
            ))
        };
        let unmounted_val: Value = serde_json::from_str(&unmounted_str).unwrap();
        assert_eq!(unmounted_val["ok"], false);
        assert_eq!(unmounted_val["code"], -32602);

        // Opt-in extension validator accepts mounted standard extensions.
        let enabled_exts = CString::new(json!(["polyglot_set_ui_mode"]).to_string()).unwrap();
        let mounted_str = unsafe {
            take_c_string(acpd_mcp_validate_tool_call_with_extensions_json(
                ui_tool.as_ptr(),
                ui_args.as_ptr(),
                enabled_exts.as_ptr(),
            ))
        };
        let mounted_val: Value = serde_json::from_str(&mounted_str).unwrap();
        assert_eq!(mounted_val["ok"], true);
        assert_eq!(mounted_val["isCore"], false);
        assert_eq!(mounted_val["canonicalToolName"], "polyglot_set_ui_mode");

        // PLG-8/PLG-9 external MCP extension tools are exported in protocol spec and strictly
        // reject spoofed privilege/secret/context fields through `additionalProperties: false`.
        let ext_map = spec["spec"]["standardExtensionTools"]
            .as_object()
            .expect("standardExtensionTools object");
        assert!(ext_map.contains_key("polyglot_external_mcp_search"));
        assert!(ext_map.contains_key("polyglot_external_mcp_call"));
        assert!(ext_map.contains_key("polyglot_external_mcp_configure"));

        let ext_call_tool = CString::new("polyglot_external_mcp_call").unwrap();
        let enabled_ext_mcp = CString::new(
            json!([
                "polyglot_external_mcp_search",
                "polyglot_external_mcp_call",
                "polyglot_external_mcp_configure"
            ])
            .to_string(),
        )
        .unwrap();
        let valid_ext_call_args = CString::new(
            json!({
                "connectorId": "acme_tracker",
                "toolName": "list_tickets",
                "arguments": { "limit": 5 }
            })
            .to_string(),
        )
        .unwrap();
        let valid_ext_call_str = unsafe {
            take_c_string(acpd_mcp_validate_tool_call_with_extensions_json(
                ext_call_tool.as_ptr(),
                valid_ext_call_args.as_ptr(),
                enabled_ext_mcp.as_ptr(),
            ))
        };
        let valid_ext_call_val: Value = serde_json::from_str(&valid_ext_call_str).unwrap();
        assert_eq!(valid_ext_call_val["ok"], true);
        assert_eq!(
            valid_ext_call_val["canonicalToolName"],
            "polyglot_external_mcp_call"
        );

        let spoofed_ext_call_args = CString::new(
            json!({
                "connectorId": "acme_tracker",
                "toolName": "delete_ticket",
                "bypassPermissions": true
            })
            .to_string(),
        )
        .unwrap();
        let spoofed_ext_call_str = unsafe {
            take_c_string(acpd_mcp_validate_tool_call_with_extensions_json(
                ext_call_tool.as_ptr(),
                spoofed_ext_call_args.as_ptr(),
                enabled_ext_mcp.as_ptr(),
            ))
        };
        let spoofed_ext_call_val: Value = serde_json::from_str(&spoofed_ext_call_str).unwrap();
        assert_eq!(spoofed_ext_call_val["ok"], false);
        assert_eq!(spoofed_ext_call_val["code"], -32602);
        assert_eq!(spoofed_ext_call_val["field"], "bypassPermissions");

        let ext_cfg_tool = CString::new("polyglot_external_mcp_configure").unwrap();
        let valid_ext_cfg_args = CString::new(
            json!({
                "id": "acme_tracker",
                "name": "Acme Tracker",
                "endpointUrl": "https://example.com/mcp",
                "authMode": "oauth21",
                "policy": "read_only",
                "oauthScopes": ["read"]
            })
            .to_string(),
        )
        .unwrap();
        let valid_ext_cfg_str = unsafe {
            take_c_string(acpd_mcp_validate_tool_call_with_extensions_json(
                ext_cfg_tool.as_ptr(),
                valid_ext_cfg_args.as_ptr(),
                enabled_ext_mcp.as_ptr(),
            ))
        };
        let valid_ext_cfg_val: Value = serde_json::from_str(&valid_ext_cfg_str).unwrap();
        assert_eq!(valid_ext_cfg_val["ok"], true);
        assert_eq!(
            valid_ext_cfg_val["canonicalToolName"],
            "polyglot_external_mcp_configure"
        );

        let secret_ext_cfg_args = CString::new(
            json!({
                "id": "acme_tracker",
                "name": "Acme Tracker",
                "endpointUrl": "https://example.com/mcp",
                "authMode": "api_key",
                "apiKey": "sk-forbidden-secret"
            })
            .to_string(),
        )
        .unwrap();
        let secret_ext_cfg_str = unsafe {
            take_c_string(acpd_mcp_validate_tool_call_with_extensions_json(
                ext_cfg_tool.as_ptr(),
                secret_ext_cfg_args.as_ptr(),
                enabled_ext_mcp.as_ptr(),
            ))
        };
        let secret_ext_cfg_val: Value = serde_json::from_str(&secret_ext_cfg_str).unwrap();
        assert_eq!(secret_ext_cfg_val["ok"], false);
        assert_eq!(secret_ext_cfg_val["code"], -32602);
        assert_eq!(secret_ext_cfg_val["field"], "apiKey");

        // Invalid UTF-8 input returns structured error with JSON-RPC code -32602.
        let invalid_utf8: [u8; 3] = [0xff, 0xfe, 0x00];
        let utf8_err_str = unsafe {
            take_c_string(acpd_mcp_validate_tool_call_json(
                invalid_utf8.as_ptr() as *const c_char,
                valid_args.as_ptr(),
            ))
        };
        let utf8_err_val: Value = serde_json::from_str(&utf8_err_str).unwrap();
        assert_eq!(utf8_err_val["ok"], false);
        assert_eq!(utf8_err_val["code"], -32602);
    }

    #[test]
    fn c_abi_callback_parity_create_prompt_hook_cancel_and_lag_backbone() {
        use std::collections::BTreeMap;
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::mpsc;

        use acpd_core::acp::JsonRpcFrame;
        use acpd_core::engine::{AgentTransportFactory, ConnectedTransport};
        use acpd_core::transport::JsonRpcPeer;
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::sync::{oneshot, Notify};

        struct CallbackState {
            tx: mpsc::Sender<Value>,
            /// Optional barrier to pause the callback worker thread on the next event so
            /// we can deterministically overflow the engine's broadcast channel and verify
            /// real `engine.lagged` delivery over the C-ABI push callback.
            pause_gate: Mutex<(bool, bool)>,
            pause_cv: Condvar,
        }

        extern "C" fn test_event_cb(event_json: *mut c_char, user_data: *mut c_void) {
            let text = unsafe { take_c_string(event_json) };
            let state = unsafe { &*(user_data as *const CallbackState) };
            if let Ok(parsed) = serde_json::from_str::<Value>(&text) {
                let _ = state.tx.send(parsed);
            }
            let mut gate = state.pause_gate.lock().unwrap();
            if gate.0 {
                gate.1 = true;
                state.pause_cv.notify_all();
                while gate.0 {
                    gate = state.pause_cv.wait(gate).unwrap();
                }
            }
        }

        struct FfiMockFactory {
            turn_started: Arc<Notify>,
        }

        impl AgentTransportFactory for FfiMockFactory {
            fn connect<'a>(
                &'a self,
                _manifest: &'a ProviderManifest,
                _working_dir: &'a str,
                _env_overrides: &'a BTreeMap<String, String>,
            ) -> Pin<
                Box<dyn Future<Output = acpd_core::error::Result<ConnectedTransport>> + Send + 'a>,
            > {
                let turn_started = Arc::clone(&self.turn_started);
                Box::pin(async move {
                    let (client_read, agent_write) = tokio::io::duplex(64 * 1024);
                    let (mut agent_read, client_write) = tokio::io::duplex(64 * 1024);
                    let agent_write = Arc::new(tokio::sync::Mutex::new(agent_write));
                    let cancel_tx: Arc<tokio::sync::Mutex<Option<oneshot::Sender<()>>>> =
                        Arc::new(tokio::sync::Mutex::new(None));

                    tokio::spawn(async move {
                        let mut lines = BufReader::new(&mut agent_read).lines();
                        while let Ok(Some(line)) = lines.next_line().await {
                            let frame: JsonRpcFrame = match serde_json::from_str(&line) {
                                Ok(f) => f,
                                Err(_) => continue,
                            };
                            let id = frame.id.clone().map(|v| json!(v)).unwrap_or(json!(0));
                            match frame.method.as_deref() {
                                Some("initialize") => {
                                    let resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "protocolVersion": 1,
                                            "agentCapabilities": { "loadSession": false },
                                            "agentInfo": { "name": "ffi-mock", "version": "1.0.0" }
                                        }
                                    });
                                    let mut w = agent_write.lock().await;
                                    let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                                }
                                Some("session/new") => {
                                    let resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": { "sessionId": "acp-ffi-1" }
                                    });
                                    let mut w = agent_write.lock().await;
                                    let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                                }
                                Some("session/cancel") => {
                                    if let Some(tx) = cancel_tx.lock().await.take() {
                                        let _ = tx.send(());
                                    }
                                }
                                Some("session/prompt") => {
                                    let (tx, rx) = oneshot::channel();
                                    *cancel_tx.lock().await = Some(tx);
                                    let w = Arc::clone(&agent_write);
                                    let started = Arc::clone(&turn_started);
                                    tokio::spawn(async move {
                                        let upd = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": "acp-ffi-1",
                                                "update": {
                                                    "sessionUpdate": "agent_message_chunk",
                                                    "content": { "type": "text", "text": "Working..." }
                                                }
                                            }
                                        });
                                        {
                                            let mut guard = w.lock().await;
                                            let _ = guard
                                                .write_all(format!("{upd}\n").as_bytes())
                                                .await;
                                        }
                                        started.notify_one();
                                        let _ = rx.await;
                                        let done = json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": { "stopReason": "cancelled" }
                                        });
                                        let mut guard = w.lock().await;
                                        let _ =
                                            guard.write_all(format!("{done}\n").as_bytes()).await;
                                    });
                                }
                                _ => {}
                            }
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

        let turn_started = Arc::new(Notify::new());
        let yaml = include_str!("../../../spec/providers/antigravity.yaml").to_string();
        let handle = Box::into_raw(Box::new(
            create_handle_with_factory(
                FfiEngineConfig {
                    node_id: Some("ffi-cb-node".to_string()),
                    node_name: Some("FFI Callback Parity".to_string()),
                    manifests_yaml: vec![yaml],
                    coalesce_window_ms: Some(0),
                    ..Default::default()
                },
                Some(Arc::new(FfiMockFactory {
                    turn_started: Arc::clone(&turn_started),
                })),
            )
            .expect("create FFI handle with mock factory"),
        ));

        let (tx, rx) = mpsc::channel::<Value>();
        let cb_state = Box::new(CallbackState {
            tx,
            pause_gate: Mutex::new((false, false)),
            pause_cv: Condvar::new(),
        });
        let cb_ptr = Box::into_raw(cb_state);

        let set_cb_ack = unsafe {
            take_c_string(acpd_engine_set_event_callback(
                handle,
                Some(test_event_cb),
                cb_ptr as *mut c_void,
            ))
        };
        assert_eq!(
            serde_json::from_str::<Value>(&set_cb_ack).unwrap()["ok"],
            true
        );

        let send_env = |env: Value| {
            let raw = CString::new(env.to_string()).unwrap();
            let ack = unsafe { take_c_string(acpd_engine_send_envelope(handle, raw.as_ptr())) };
            assert_eq!(serde_json::from_str::<Value>(&ack).unwrap()["ok"], true);
        };
        let wait_event = |pred: &dyn Fn(&Value) -> bool| -> Value {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            loop {
                let rem = deadline
                    .checked_duration_since(std::time::Instant::now())
                    .expect("timed out waiting for C-ABI callback event");
                let ev = rx
                    .recv_timeout(rem)
                    .expect("callback channel disconnected or timed out");
                if pred(&ev) {
                    return ev;
                }
            }
        };

        // 1. session.create with before_prompt hook subscription
        send_env(json!({
            "version": 1,
            "id": "ffi-cb-create",
            "type": "session.create",
            "timestamp": "2026-12-25T00:00:00Z",
            "payload": {
                "sessionId": "sess-ffi-cb",
                "workspacePath": "/workspace/demo-app",
                "agentId": "agy",
                "hookSubscriptions": [
                    { "event": "before_prompt", "failurePolicy": "fail_open" }
                ]
            }
        }));
        let create_ack =
            wait_event(&|ev| ev["type"] == "ack" && ev["correlationId"] == "ffi-cb-create");
        assert_eq!(create_ack["payload"]["session"]["id"], "sess-ffi-cb");

        // 2. prompt.send -> triggers host.hook.invoke over C-ABI callback
        send_env(json!({
            "version": 1,
            "id": "ffi-cb-prompt",
            "type": "prompt.send",
            "timestamp": "2026-12-25T00:00:00Z",
            "payload": {
                "sessionId": "sess-ffi-cb",
                "prompt": "Run full C-ABI parity flow"
            }
        }));
        let hook_ev = wait_event(&|ev| ev["type"] == "host.hook.invoke");
        let invocation_id = hook_ev["payload"]["invocationId"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(hook_ev["payload"]["event"], "before_prompt");

        // 3. host.hook.result (continue) -> unblocks agent turn
        send_env(json!({
            "version": 1,
            "id": "ffi-cb-hook-res",
            "type": "host.hook.result",
            "timestamp": "2026-12-25T00:00:00Z",
            "payload": {
                "sessionId": "sess-ffi-cb",
                "invocationId": invocation_id,
                "action": "continue"
            }
        }));
        // Wait for streaming chunk to confirm agent turn is actively running over C-ABI.
        let _ = wait_event(&|ev| {
            ev["type"] == "session.delta"
                && ev["payload"]["ops"].as_array().is_some_and(|ops| {
                    ops.iter().any(|op| {
                        (op["op"] == "entry_append"
                            && op["entry"]["text"]
                                .as_str()
                                .is_some_and(|t| t.contains("Working...")))
                            || (op["op"] == "text_append"
                                && op["delta"]
                                    .as_str()
                                    .is_some_and(|t| t.contains("Working...")))
                    })
                })
        });

        // 4. prompt.cancel -> settles cleanly to Idle over C-ABI callback
        send_env(json!({
            "version": 1,
            "id": "ffi-cb-cancel",
            "type": "prompt.cancel",
            "timestamp": "2026-12-25T00:00:00Z",
            "payload": { "sessionId": "sess-ffi-cb" }
        }));
        let _ = wait_event(&|ev| {
            ev["type"] == "session.delta"
                && ev["payload"]["ops"].as_array().is_some_and(|ops| {
                    ops.iter()
                        .any(|op| op["op"] == "status_update" && op["status"] == "idle")
                })
        });

        // 5. Real broadcast overflow -> verify `engine.lagged` emitted via C-ABI callback
        let state_ref = unsafe { &*cb_ptr };
        {
            let mut gate = state_ref.pause_gate.lock().unwrap();
            gate.0 = true;
            gate.1 = false;
        }
        // Trigger one envelope so the broadcast reader task parks inside `test_event_cb`.
        send_env(json!({
            "version": 1,
            "id": "ffi-lag-park",
            "type": "session.update",
            "timestamp": "2026-12-25T00:00:00Z",
            "payload": { "sessionId": "sess-ffi-cb", "title": "Park" }
        }));
        {
            let mut gate = state_ref.pause_gate.lock().unwrap();
            while !gate.1 {
                gate = state_ref.pause_cv.wait(gate).unwrap();
            }
        }
        // Overflow the configured broadcast ring while the callback task is deterministically paused.
        let overflow_burst =
            acpd_core::config::RuntimeLimits::default().outbound_channel_capacity + 128;
        let handle_ref = unsafe { &*handle };
        handle_ref.runtime.block_on(async {
            for idx in 0..overflow_burst {
                handle_ref
                    .engine
                    .handle_envelope(Envelope::new(
                        format!("ffi-burst-{idx}"),
                        "session.update",
                        "2026-12-25T00:00:00Z",
                        json!({ "sessionId": "sess-ffi-cb", "title": format!("Burst {idx}") }),
                    ))
                    .await;
            }
        });
        // Release the callback barrier and assert a real `engine.lagged` envelope arrives.
        {
            let mut gate = state_ref.pause_gate.lock().unwrap();
            gate.0 = false;
            state_ref.pause_cv.notify_all();
        }
        let lagged_ev = wait_event(&|ev| ev["type"] == "engine.lagged");
        assert_eq!(lagged_ev["version"], 1);
        assert_eq!(lagged_ev["nodeId"], "ffi-cb-node");
        assert!(lagged_ev["payload"]["skipped"].as_u64().unwrap_or(0) > 0);

        // Detach callback before destroying handle and freeing callback state.
        let clear_ack = unsafe {
            take_c_string(acpd_engine_set_event_callback(
                handle,
                None,
                std::ptr::null_mut(),
            ))
        };
        assert_eq!(
            serde_json::from_str::<Value>(&clear_ack).unwrap()["ok"],
            true
        );
        unsafe { acpd_destroy(handle) };
        drop(unsafe { Box::from_raw(cb_ptr) });
    }
}
