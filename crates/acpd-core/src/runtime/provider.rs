//! Provider manifest runtime upsert/remove, capability probing, authentication, logout, and queries.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::{oneshot, Mutex};

use crate::acp::{
    parse_session_update, AvailableCommand, ConfigOption, ContentBlock, SessionUpdateNotification,
};
use crate::client::AcpClient;
use crate::error::{AcpdError, Result};
use crate::hub::{
    Envelope, ProviderAuthCancelRequest, ProviderAuthRequest, ProviderAuthStderrEvent,
    ProviderLogoutRequest, ProviderProbeRequest, ProviderQueryRequest, ProviderRemoveRequest,
    ProviderUpsertRequest,
};
use crate::now_rfc3339;
use crate::provider::{
    AgentConfigSlot, ConfigSlotsConfig, LaunchConfig, PlatformSearchPaths, ProviderAuthConfig,
    ProviderCapabilities, ProviderExtensions, ProviderManifest,
};
use crate::transport::PeerEvent;

use super::inventory::{merge_preserved_agent_capabilities, probe_agents};
use super::{new_msg_id, AcpdEngine};

impl AcpdEngine {
    pub(super) async fn handle_provider_upsert(&self, corr_id: String, req: ProviderUpsertRequest) {
        let mut manifests = self.inner.manifests.lock().await;
        if let Some(existing) = manifests.iter_mut().find(|m| m.id == req.id) {
            existing.name = req.name;
            existing.provider_kind = req.provider_kind;
            existing.is_built_in = req.is_built_in;
            existing.launch.command = req.command;
            existing.launch.args = req.args;
            existing.launch.env_templates = req.env;
            if let Some(t) = req.connect_timeout_secs {
                existing.launch.connect_timeout_secs = t;
            }
            if !req.fallback_search_paths.is_empty() {
                if cfg!(windows) {
                    existing.fallback_search_paths.windows = req.fallback_search_paths;
                } else {
                    existing.fallback_search_paths.unix = req.fallback_search_paths;
                }
            }
        } else {
            let mut fallbacks = PlatformSearchPaths::default();
            if cfg!(windows) {
                fallbacks.windows = req.fallback_search_paths;
            } else {
                fallbacks.unix = req.fallback_search_paths;
            }
            manifests.push(ProviderManifest {
                schema_version: 1,
                id: req.id,
                name: req.name,
                provider_kind: req.provider_kind,
                is_built_in: req.is_built_in,
                launch: LaunchConfig {
                    command: req.command,
                    args: req.args,
                    env_templates: req.env,
                    version_args: vec!["--version".to_string()],
                    auth_check_args: Vec::new(),
                    login_command_hint: None,
                    connect_timeout_secs: req.connect_timeout_secs.unwrap_or(25),
                    cold_start_connect_timeout_secs: None,
                    custom_api_mode: None,
                    prewarm: None,
                },
                fallback_search_paths: fallbacks,
                capabilities: ProviderCapabilities::default(),
                config_slots: ConfigSlotsConfig::default(),
                extensions: ProviderExtensions::default(),
                auth: ProviderAuthConfig::default(),
            });
        }
        let refreshed = probe_agents(&manifests);
        drop(manifests);
        {
            let mut agents = self.inner.agents.lock().await;
            *agents = merge_preserved_agent_capabilities(&agents, refreshed);
        }
        self.inner.agents_dirty.store(true, Ordering::Release);

        self.emit_ack(corr_id, Some("provider_upserted".to_string()), None);
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    pub(super) async fn handle_provider_remove(&self, corr_id: String, req: ProviderRemoveRequest) {
        let mut manifests = self.inner.manifests.lock().await;
        manifests.retain(|m| m.id != req.provider_id);
        let refreshed = probe_agents(&manifests);
        drop(manifests);
        {
            let mut agents = self.inner.agents.lock().await;
            *agents = merge_preserved_agent_capabilities(&agents, refreshed);
        }
        self.inner.agents_dirty.store(true, Ordering::Release);

        self.emit_ack(corr_id, Some("provider_removed".to_string()), None);
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    // Legacy complexity (26/25); split during follow-up refactor.
    #[allow(clippy::cognitive_complexity)]
    pub(super) async fn handle_provider_probe(&self, corr_id: String, req: ProviderProbeRequest) {
        let Some(manifest) = self.find_manifest(&req.provider_id).await else {
            self.emit_error(
                corr_id,
                "provider_not_found",
                format!("provider \"{}\" not found", req.provider_id),
            );
            return;
        };
        let cwd = req.working_directory.unwrap_or_default();
        let connected = match self
            .inner
            .transport_factory
            .connect(&manifest, &cwd, &req.env_overrides)
            .await
        {
            Ok(c) => c,
            Err(err) => {
                self.emit_error(corr_id, "provider_probe_failed", err.to_string());
                return;
            }
        };
        let mut child = connected.child;
        let client = AcpClient::new(connected.peer);

        // Collect available_commands_update notifications emitted right after session/new.
        let collected_commands = Arc::new(Mutex::new(Vec::<crate::acp::AvailableCommand>::new()));
        let cmd_sink = Arc::clone(&collected_commands);
        let probe_manifest = manifest.clone();
        let mut events = connected.events;
        let pump = tokio::spawn(async move {
            while let Some(ev) = events.recv().await {
                if let PeerEvent::Notification { method, params } = ev {
                    if probe_manifest.is_session_update_notification(&method) {
                        if let Some(val) = params {
                            if let Ok(notif) =
                                serde_json::from_value::<SessionUpdateNotification>(val)
                            {
                                if let crate::acp::ParsedSessionUpdate::AvailableCommandsUpdate {
                                    commands,
                                } = parse_session_update(&notif.update)
                                {
                                    *cmd_sink.lock().await = commands;
                                }
                            }
                        }
                    }
                }
            }
        });

        let client_meta = if manifest.capabilities.client_initialize_meta.is_null() {
            None
        } else {
            Some(manifest.capabilities.client_initialize_meta.clone())
        };
        let timeouts = &self.inner.config.runtime.timeouts;
        let timeout = Duration::from_secs(manifest.launch.connect_timeout_secs)
            .max(timeouts.provider_probe_min);
        let init_res = tokio::time::timeout(
            timeout,
            client.initialize("polyglot-acpd", env!("CARGO_PKG_VERSION"), client_meta),
        )
        .await;

        type ProbedCaps = (
            Vec<ConfigOption>,
            Option<BTreeMap<String, Vec<ConfigOption>>>,
            Option<String>,
            Vec<AvailableCommand>,
            Option<bool>,
        );
        let mut extra = BTreeMap::new();
        let mut probed_caps: Option<ProbedCaps> = None;
        let outcome: Result<()> = match init_res {
            Ok(Ok(init)) => {
                let native_steer = init.supports_native_steer();
                extra.insert("providerId".to_string(), json!(manifest.id));
                extra.insert("protocolVersion".to_string(), json!(init.protocol_version));
                extra.insert("agentInfo".to_string(), json!(init.agent_info));
                extra.insert(
                    "agentCapabilities".to_string(),
                    json!(init.agent_capabilities),
                );
                extra.insert("authMethods".to_string(), json!(init.auth_methods));
                extra.insert("supportsNativeSteer".to_string(), json!(native_steer));
                probed_caps = Some((Vec::new(), None, None, Vec::new(), Some(native_steer)));

                if req.include_session_probe {
                    if let Ok(Ok(sess)) =
                        tokio::time::timeout(timeout, client.new_session(&cwd, Vec::new(), None))
                            .await
                    {
                        extra.insert("configOptions".to_string(), json!(sess.config_options));
                        let tier_name = manifest.extract_tier_name(&sess);
                        extra.insert("tierName".to_string(), json!(tier_name));

                        let mut by_model_typed: Option<BTreeMap<String, Vec<ConfigOption>>> = None;
                        if req.include_model_config_probe {
                            if let Some(model_opt) = manifest
                                .find_option_for_slot(&sess.config_options, AgentConfigSlot::Model)
                            {
                                let mut by_model = serde_json::Map::new();
                                let mut typed = BTreeMap::new();
                                by_model.insert(
                                    model_opt.current_value.clone(),
                                    json!(sess.config_options),
                                );
                                typed.insert(
                                    model_opt.current_value.clone(),
                                    sess.config_options.clone(),
                                );
                                for choice in &model_opt.options {
                                    if choice.value == model_opt.current_value {
                                        continue;
                                    }
                                    if let Ok(Ok(updated)) = tokio::time::timeout(
                                        timeouts.provider_probe_model_config,
                                        client.set_config_option(
                                            &sess.session_id,
                                            &model_opt.id,
                                            &choice.value,
                                        ),
                                    )
                                    .await
                                    {
                                        if !updated.config_options.is_empty() {
                                            by_model.insert(
                                                choice.value.clone(),
                                                json!(updated.config_options),
                                            );
                                            typed.insert(
                                                choice.value.clone(),
                                                updated.config_options,
                                            );
                                        }
                                    }
                                }
                                extra.insert(
                                    "modelConfigOptions".to_string(),
                                    Value::Object(by_model),
                                );
                                by_model_typed = Some(typed);
                            }
                        }

                        tokio::time::sleep(timeouts.provider_probe_commands_drain).await;
                        let cmds = collected_commands.lock().await.clone();
                        extra.insert("commands".to_string(), json!(cmds));
                        probed_caps = Some((
                            sess.config_options,
                            by_model_typed,
                            tier_name,
                            cmds,
                            Some(native_steer),
                        ));
                    }
                }
                Ok(())
            }
            Ok(Err(err)) => Err(err),
            Err(_) => Err(AcpdError::Timeout(format!(
                "{} probe timed out",
                manifest.name
            ))),
        };

        client.close().await;
        pump.abort();
        if let Some(mut c) = child.take() {
            c.kill_tree().await;
        }

        if let Some((cfg_opts, by_model, tier_name, cmds, native_steer)) = probed_caps {
            if self
                .cache_agent_capabilities(
                    &manifest.id,
                    &cfg_opts,
                    by_model,
                    tier_name,
                    Some(cmds),
                    native_steer,
                )
                .await
            {
                self.emit(self.build_incremental_inventory_envelope().await);
            }
        }

        match outcome {
            Ok(()) => {
                self.emit_ack_extra(corr_id, Some("provider_probed".to_string()), None, extra)
            }
            Err(err) => self.emit_error(corr_id, "provider_probe_failed", err.to_string()),
        }
    }

    pub(super) async fn handle_provider_auth(&self, corr_id: String, req: ProviderAuthRequest) {
        let Some(manifest) = self.find_manifest(&req.provider_id).await else {
            self.emit_error(
                corr_id,
                "provider_not_found",
                format!("provider \"{}\" not found", req.provider_id),
            );
            return;
        };
        let cwd = req.working_directory.unwrap_or_default();
        let connected = match self
            .inner
            .transport_factory
            .connect(&manifest, &cwd, &req.env_overrides)
            .await
        {
            Ok(c) => c,
            Err(err) => {
                self.emit_error(corr_id, "provider_auth_failed", err.to_string());
                return;
            }
        };
        let mut child = connected.child;
        let client = AcpClient::new(connected.peer);
        let auth_sid = format!("provider_auth:{}", manifest.id);
        self.spawn_peer_event_pump(auth_sid.clone(), None, manifest.clone(), connected.events);

        let stderr_pump = connected.stderr.map(|mut rx| {
            let engine = self.clone();
            let provider_id = manifest.id.clone();
            tokio::spawn(async move {
                while let Some(line) = rx.recv().await {
                    let payload = ProviderAuthStderrEvent {
                        provider_id: provider_id.clone(),
                        line,
                    };
                    if let Ok(mut env) = Envelope::from_typed(
                        new_msg_id(),
                        "provider.auth.stderr",
                        now_rfc3339(),
                        &payload,
                    ) {
                        env.node_id = Some(engine.inner.config.node_id.clone());
                        engine.emit(env);
                    }
                }
            })
        });

        let (cancel_tx, mut cancel_rx) = oneshot::channel::<()>();
        {
            let mut cancels = self.inner.auth_cancels.lock().await;
            if let Some(prev) = cancels.insert(manifest.id.clone(), cancel_tx) {
                let _ = prev.send(());
            }
        }

        let client_meta = if manifest.capabilities.client_initialize_meta.is_null() {
            None
        } else {
            Some(manifest.capabilities.client_initialize_meta.clone())
        };
        let timeouts = &self.inner.config.runtime.timeouts;
        let timeout = Duration::from_secs(manifest.launch.connect_timeout_secs)
            .max(timeouts.provider_auth_min);
        let mut extra = BTreeMap::new();
        let res = tokio::select! {
            _ = &mut cancel_rx => Err(AcpdError::Transport("Sign-in cancelled.".to_string())),
            outcome = async {
                let init = tokio::time::timeout(
                    timeout,
                    client.initialize("polyglot-acpd", env!("CARGO_PKG_VERSION"), client_meta),
                )
                .await
                .map_err(|_| AcpdError::Timeout("initialize timed out".to_string()))??;
                if !init.auth_methods.is_empty() {
                    extra.insert("authMethods".to_string(), json!(init.auth_methods));
                }
                let supports_logout = init
                    .agent_capabilities
                    .get("auth")
                    .and_then(|a| a.get("logout"))
                    .is_some_and(|v| !v.is_null() && v != &Value::Bool(false));
                if req.logout_first && supports_logout {
                    let _ = tokio::time::timeout(timeouts.provider_auth_min, client.logout()).await;
                }
                client.authenticate(&req.method_id, req.meta).await
            } => outcome,
        };

        self.inner.auth_cancels.lock().await.remove(&manifest.id);
        self.inner
            .approvals
            .lock()
            .await
            .retain(|_, a| a.event.session_id != auth_sid);
        if let Some(pump) = stderr_pump {
            pump.abort();
        }
        client.close().await;
        if let Some(mut c) = child.take() {
            c.kill_tree().await;
        }

        match res {
            Ok(()) => self.emit_ack_extra(corr_id, Some("authenticated".to_string()), None, extra),
            Err(err) => self.emit_error(corr_id, "provider_auth_failed", err.to_string()),
        }
    }

    pub(super) async fn handle_provider_logout(&self, corr_id: String, req: ProviderLogoutRequest) {
        let Some(manifest) = self.find_manifest(&req.provider_id).await else {
            self.emit_error(
                corr_id,
                "provider_not_found",
                format!("provider \"{}\" not found", req.provider_id),
            );
            return;
        };
        let cwd = req.working_directory.unwrap_or_default();
        let connected = match self
            .inner
            .transport_factory
            .connect(&manifest, &cwd, &req.env_overrides)
            .await
        {
            Ok(c) => c,
            Err(err) => {
                self.emit_error(corr_id, "provider_logout_failed", err.to_string());
                return;
            }
        };
        let mut child = connected.child;
        let client = AcpClient::new(connected.peer);

        let timeout = Duration::from_secs(manifest.launch.connect_timeout_secs)
            .max(self.inner.config.runtime.timeouts.provider_probe_min);
        let res = match tokio::time::timeout(
            timeout,
            client.initialize("polyglot-acpd", env!("CARGO_PKG_VERSION"), None),
        )
        .await
        {
            Ok(Ok(_)) => client.logout().await,
            Ok(Err(e)) => Err(e),
            Err(_) => Err(AcpdError::Timeout("initialize timed out".to_string())),
        };

        client.close().await;
        if let Some(mut c) = child.take() {
            c.kill_tree().await;
        }

        match res {
            Ok(()) => self.emit_ack(corr_id, Some("logged_out".to_string()), None),
            Err(err) => self.emit_error(corr_id, "provider_logout_failed", err.to_string()),
        }
    }

    pub(super) async fn handle_provider_query(&self, corr_id: String, req: ProviderQueryRequest) {
        let Some(manifest) = self.find_manifest(&req.provider_id).await else {
            self.emit_error(
                corr_id,
                "provider_not_found",
                format!("provider \"{}\" not found", req.provider_id),
            );
            return;
        };
        let cwd = req.working_directory.unwrap_or_default();
        let connected = match self
            .inner
            .transport_factory
            .connect(&manifest, &cwd, &req.env_overrides)
            .await
        {
            Ok(c) => c,
            Err(err) => {
                self.emit_error(corr_id, "provider_query_failed", err.to_string());
                return;
            }
        };
        let mut child = connected.child;
        let client = AcpClient::new(connected.peer);

        let collected_text = Arc::new(Mutex::new(String::new()));
        let want_prompt = req
            .prompt_text
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        let query_manifest = manifest.clone();
        let mut events = connected.events;
        let collector_buf = Arc::clone(&collected_text);
        let collector = tokio::spawn(async move {
            while let Some(ev) = events.recv().await {
                if !want_prompt {
                    continue;
                }
                if let PeerEvent::Notification {
                    method,
                    params: Some(params),
                } = ev
                {
                    if !query_manifest.is_session_update_notification(&method) {
                        continue;
                    }
                    if let Ok(notif) = serde_json::from_value::<SessionUpdateNotification>(params) {
                        if let crate::acp::ParsedSessionUpdate::AgentMessageChunk { text, .. } =
                            parse_session_update(&notif.update)
                        {
                            collector_buf.lock().await.push_str(&text);
                        }
                    }
                }
            }
        });
        let saw_unauth_stderr = Arc::new(AtomicBool::new(false));
        let stderr_watch = connected.stderr.map(|mut rx| {
            let unauth_re = manifest.unauthenticated_stderr_regex_set();
            let unauth_flag = Arc::clone(&saw_unauth_stderr);
            tokio::spawn(async move {
                while let Some(line) = rx.recv().await {
                    if unauth_re.as_ref().is_some_and(|re| re.is_match(&line)) {
                        unauth_flag.store(true, Ordering::Release);
                    }
                }
            })
        });

        let client_meta = if manifest.capabilities.client_initialize_meta.is_null() {
            None
        } else {
            Some(manifest.capabilities.client_initialize_meta.clone())
        };
        let timeouts = &self.inner.config.runtime.timeouts;
        let timeout = Duration::from_secs(manifest.launch.connect_timeout_secs)
            .max(timeouts.provider_auth_min);
        let mut extra = BTreeMap::new();

        let res: Result<()> = async {
            let _init = tokio::time::timeout(
                timeout,
                client.initialize("polyglot-acpd", env!("CARGO_PKG_VERSION"), client_meta),
            )
            .await
            .map_err(|_| AcpdError::Timeout("initialize timed out".to_string()))??;

            if !req.extension_methods.is_empty() || !req.optional_extension_methods.is_empty() {
                let mut ext_results = serde_json::Map::new();
                for method in &req.extension_methods {
                    let val = tokio::time::timeout(
                        timeouts.provider_query_rpc,
                        client.send_extension_request(method, json!({})),
                    )
                    .await
                    .map_err(|_| AcpdError::Timeout(format!("{method} timed out")))??;
                    ext_results.insert(method.clone(), val);
                }
                for method in &req.optional_extension_methods {
                    if let Ok(Ok(val)) = tokio::time::timeout(
                        timeouts.provider_query_optional_rpc,
                        client.send_extension_request(method, json!({})),
                    )
                    .await
                    {
                        ext_results.insert(method.clone(), val);
                    }
                }
                extra.insert("extensionResults".to_string(), Value::Object(ext_results));
            }

            if let Some(prompt_text) = req.prompt_text.filter(|s| !s.trim().is_empty()) {
                let sess = tokio::time::timeout(
                    timeouts.provider_query_prompt,
                    client.new_session(&cwd, Vec::new(), None),
                )
                .await
                .map_err(|_| AcpdError::Timeout("session/new timed out".to_string()))??;
                let _ = tokio::time::timeout(
                    timeouts.provider_query_prompt,
                    client.prompt(
                        &sess.session_id,
                        vec![ContentBlock::Text { text: prompt_text }],
                    ),
                )
                .await
                .map_err(|_| AcpdError::Timeout("session/prompt timed out".to_string()))??;
            }
            Ok(())
        }
        .await;

        client.close().await;
        if let Some(mut c) = child.take() {
            c.kill_tree().await;
        }
        if let Some(watch) = stderr_watch {
            let _ = tokio::time::timeout(Duration::from_millis(50), watch).await;
        }
        if want_prompt {
            let _ = tokio::time::timeout(timeouts.provider_query_drain, collector).await;
            let text = collected_text.lock().await.clone();
            extra.insert("text".to_string(), json!(text));
        } else {
            collector.abort();
        }

        match res {
            Ok(()) => self.emit_ack_extra(corr_id, Some("queried".to_string()), None, extra),
            Err(err) => {
                let code = if err.is_auth_required() || saw_unauth_stderr.load(Ordering::Acquire) {
                    "auth_required"
                } else {
                    "provider_query_failed"
                };
                self.emit_error(corr_id, code, err.to_string());
            }
        }
    }

    pub(super) async fn handle_provider_auth_cancel(
        &self,
        corr_id: String,
        req: ProviderAuthCancelRequest,
    ) {
        if let Some(tx) = self
            .inner
            .auth_cancels
            .lock()
            .await
            .remove(&req.provider_id)
        {
            let _ = tx.send(());
        }
        self.emit_ack(corr_id, Some("auth_cancel_sent".to_string()), None);
    }
}
