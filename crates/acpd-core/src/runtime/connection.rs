//! Live ACP agent connection management, 3-tier cold resume, preference hydration, and peer event pumping.

use std::time::Duration;

use serde_json::Value;
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::acp::{parse_session_update, SessionUpdateNotification};
use crate::client::AcpClient;
use crate::error::{AcpdError, Result};
use crate::hub::{
    AgentActivityState, ProviderAffinityRecord, SessionStatus, SteerPhase, TranscriptDeltaOp,
    TranscriptEntry,
};
use crate::now_rfc3339;
use crate::semantic::SemanticEvent;
use crate::transport::PeerEvent;

use super::session::build_handoff_summary;
use super::{
    AcpdEngine, CompactionInterrupt, LiveAgentHandle, PendingBoundaryCompaction, TurnInterrupt,
    MAX_MID_TURN_AUTO_COMPACT_STREAK,
};
use crate::provider::{AgentConfigSlot, ProviderManifest};

/// Identifies which session-exclusive owner initiated `ensure_connected`, preventing a
/// cancelled or superseded connection attempt from overwriting `active_conn_id` or `live`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ConnectOwner {
    Turn(u64),
    Compaction(u64),
}

impl ConnectOwner {
    fn matches(self, sess: &super::ManagedSession) -> bool {
        match self {
            Self::Turn(gen) => sess.active_turn_gen == gen,
            Self::Compaction(gen) => sess.active_compaction_gen == Some(gen),
        }
    }
}

impl AcpdEngine {
    /// Ensures a live ACP subprocess + session exists for `session_id`, executing the 3-tier cold
    /// resume waterfall without any database dependency:
    /// 1. `session/resume`
    /// 2. `session/load` (with replay dedup)
    /// 3. `session/new` (with handoff context fallback)
    pub(super) async fn ensure_connected(
        &self,
        session_id: &str,
        owner: ConnectOwner,
        exclude_entry_id: Option<&str>,
    ) -> Result<(AcpClient, String)> {
        let (
            agent_id,
            workspace_path,
            full_handoff_summary,
            delta_handoff_summary,
            affinity,
            mcp_servers,
            system_prompt,
            env_overrides,
            compaction_policy,
            known_context_size,
        ) = {
            let mut map = self.inner.sessions.lock().await;
            let sess = map
                .get_mut(session_id)
                .ok_or_else(|| AcpdError::NotFound(format!("session \"{session_id}\"")))?;
            if !owner.matches(sess) {
                return Err(AcpdError::Protocol(
                    "connection attempt superseded".to_string(),
                ));
            }
            // Build active canonical mainline history strictly excluding detached and side-branch
            // entries. Keep the unfiltered active mainline slice when locating sync watermarks
            // (`live_synced_up_to_entry_id` / `synced_up_to_entry_id`) so excluding the active
            // turn's own entry or still-queued child-completion entries can never collapse
            // `position()` to `None => 0` and re-inject full history.
            let pending_queued_cc_ids: std::collections::HashSet<&str> = sess
                .queued_prompts
                .iter()
                .filter_map(|q| q.child_completion_entry_id.as_deref())
                .collect();
            let active_mainline: Vec<TranscriptEntry> = sess
                .state
                .entries
                .iter()
                .filter(|e| {
                    !crate::reducer::entry_is_detached(e)
                        && crate::reducer::entry_branch_id(e).is_none()
                        && crate::reducer::entry_subagent_id(e).is_none()
                })
                .cloned()
                .collect();
            let is_excluded = |e: &TranscriptEntry| {
                let eid = crate::reducer::entry_id_of(e);
                exclude_entry_id == Some(eid) || pending_queued_cc_ids.contains(eid)
            };

            if let (Some(live), Some(acp_sid)) = (&sess.live, &sess.state.acp_session_id) {
                if !live.client.peer().is_closed() {
                    // Hot connection fast-path: inject any unconsumed mainline entries added
                    // outside this live turn (e.g. broadcast user prompts or landed branch
                    // replies — including branches that landed mid-turn while mainline was busy)
                    // into `pending_handoff_context` so a hot mainline agent is never blind
                    // to landed side branches (ADR 0007 P0-01).
                    if sess.pending_handoff_context.is_none() && !active_mainline.is_empty() {
                        let tail_start = match sess.live_synced_up_to_entry_id.as_deref() {
                            Some(synced_id) => active_mainline
                                .iter()
                                .position(|e| crate::reducer::entry_id_of(e) == synced_id)
                                .map(|pos| pos + 1)
                                .unwrap_or(0),
                            None => 0,
                        };
                        let unseen_set: std::collections::HashSet<&str> = sess
                            .unseen_mainline_entry_ids
                            .iter()
                            .map(String::as_str)
                            .collect();
                        let delta_entries: Vec<TranscriptEntry> = active_mainline
                            .iter()
                            .enumerate()
                            .filter(|(idx, e)| {
                                !is_excluded(e)
                                    && (*idx >= tail_start
                                        || unseen_set.contains(crate::reducer::entry_id_of(e)))
                            })
                            .map(|(_, e)| e.clone())
                            .collect();
                        if !delta_entries.is_empty() {
                            sess.pending_handoff_context = build_handoff_summary(
                                &delta_entries,
                                true,
                                &self.inner.config.host_policy,
                            );
                        }
                        sess.unseen_mainline_entry_ids.clear();
                    }
                    return Ok((live.client.clone(), acp_sid.clone()));
                }
            }
            sess.replaying_load = false;
            sess.state.header.status = SessionStatus::Connecting;
            let agent_id = sess.state.header.agent_id.clone();
            let current_epoch = sess.state.mainline_epoch;
            let aff = sess
                .provider_affinities
                .get(&agent_id)
                .filter(|a| !a.invalidated && a.mainline_epoch == current_epoch)
                .cloned();
            let policy = &self.inner.config.host_policy;
            let full_mainline: Vec<TranscriptEntry> = active_mainline
                .iter()
                .filter(|e| !is_excluded(e))
                .cloned()
                .collect();
            let full_summary = build_handoff_summary(&full_mainline, false, policy).or_else(|| {
                sess.hydrated_fallback_summary
                    .clone()
                    .map(|raw| policy.wrap_handoff_context(&raw))
            });
            let unseen_set: std::collections::HashSet<&str> = sess
                .unseen_mainline_entry_ids
                .iter()
                .map(String::as_str)
                .collect();
            let delta_summary = aff.as_ref().and_then(|record| {
                let tail_start = match record.synced_up_to_entry_id.as_deref() {
                    Some(synced_id) => active_mainline
                        .iter()
                        .position(|e| crate::reducer::entry_id_of(e) == synced_id)
                        .map(|pos| pos + 1)
                        .unwrap_or(0),
                    None => (record.synced_entry_count as usize).min(active_mainline.len()),
                };
                let delta_entries: Vec<TranscriptEntry> = active_mainline
                    .iter()
                    .enumerate()
                    .filter(|(idx, e)| {
                        !is_excluded(e)
                            && (*idx >= tail_start
                                || unseen_set.contains(crate::reducer::entry_id_of(e)))
                    })
                    .map(|(_, e)| e.clone())
                    .collect();
                if !delta_entries.is_empty() {
                    build_handoff_summary(&delta_entries, true, policy)
                } else {
                    None
                }
            });
            (
                agent_id,
                sess.state.header.workspace_path.clone(),
                full_summary,
                delta_summary,
                aff,
                sess.mcp_servers.clone(),
                sess.system_prompt.clone(),
                sess.env_overrides.clone(),
                sess.compaction_policy.clone(),
                sess.state.usage.context_size,
            )
        };

        let manifest = self.find_manifest(&agent_id).await.ok_or_else(|| {
            AcpdError::NotFound(format!("provider manifest \"{agent_id}\" not loaded"))
        })?;

        let mut effective_env = env_overrides;
        let mut injected_native_auto_compact_env = false;
        if let Some(env_key) = manifest
            .extensions
            .compaction
            .auto_compact_env_var
            .as_deref()
            .filter(|k| !k.trim().is_empty())
        {
            if !effective_env.contains_key(env_key) {
                if let Some(val) = compaction_policy.to_provider_env_value(
                    manifest.extensions.compaction.env_supports_percent,
                    known_context_size,
                ) {
                    effective_env.insert(env_key.to_string(), val);
                    injected_native_auto_compact_env = true;
                }
            } else {
                injected_native_auto_compact_env = true;
            }
        }

        let mut connected = self
            .inner
            .transport_factory
            .connect(&manifest, &workspace_path, &effective_env)
            .await?;
        let client = AcpClient::new(connected.peer);

        // Register a unique connection ID BEFORE spawning the inbound event pump so stale
        // notifications/EOF from superseded transports are ignored and EOF during startup is
        // attributable to the active connection.
        let conn_id = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(session_id) else {
                drop(map);
                client.close().await;
                if let Some(mut child) = connected.child.take() {
                    child.kill_tree().await;
                }
                return Err(AcpdError::NotFound(format!("session \"{session_id}\"")));
            };
            if !owner.matches(sess) {
                drop(map);
                client.close().await;
                if let Some(mut child) = connected.child.take() {
                    child.kill_tree().await;
                }
                return Err(AcpdError::Protocol(
                    "connection attempt superseded".to_string(),
                ));
            }
            sess.next_conn_id = sess.next_conn_id.wrapping_add(1);
            let cid = sess.next_conn_id;
            sess.active_conn_id = Some(cid);
            sess.replaying_load = false;
            cid
        };

        // Spawn inbound event pump BEFORE initialize/load so notifications arrive in order.
        self.spawn_peer_event_pump(
            session_id.to_string(),
            Some(conn_id),
            manifest.clone(),
            connected.events,
        );

        let client_meta = if manifest.capabilities.client_initialize_meta.is_null() {
            None
        } else {
            Some(manifest.capabilities.client_initialize_meta.clone())
        };
        let init_timeout = Duration::from_secs(manifest.launch.connect_timeout_secs)
            .max(self.inner.config.runtime.timeouts.min_connect_init);
        let setup_timeout = self.inner.config.runtime.timeouts.session_setup;

        let init_result = match tokio::time::timeout(
            init_timeout,
            client.initialize("polyglot-acpd", env!("CARGO_PKG_VERSION"), client_meta),
        )
        .await
        {
            Ok(Ok(res)) => res,
            Ok(Err(err)) => {
                {
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(session_id) {
                        if sess.active_conn_id == Some(conn_id) {
                            sess.active_conn_id = None;
                            sess.replaying_load = false;
                        }
                    }
                }
                client.close().await;
                if let Some(mut child) = connected.child.take() {
                    child.kill_tree().await;
                }
                return Err(err);
            }
            Err(_) => {
                {
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(session_id) {
                        if sess.active_conn_id == Some(conn_id) {
                            sess.active_conn_id = None;
                            sess.replaying_load = false;
                        }
                    }
                }
                client.close().await;
                if let Some(mut child) = connected.child.take() {
                    child.kill_tree().await;
                }
                return Err(AcpdError::Timeout(format!(
                    "{} initialize timed out",
                    manifest.name
                )));
            }
        };

        let allow_http_mcp =
            crate::providers::supports_http_mcp_for_provider(&init_result, &manifest);
        let filtered_mcp_servers: Vec<Value> = mcp_servers
            .into_iter()
            .filter(|srv| {
                let kind = srv.get("type").and_then(Value::as_str).unwrap_or("");
                if matches!(kind, "http" | "sse") {
                    allow_http_mcp
                } else {
                    true
                }
            })
            .map(|mut srv| {
                if let Some(obj) = srv.as_object_mut() {
                    obj.remove("stripInBranch");
                    obj.remove("allowInReadonlyBranch");
                }
                srv
            })
            .collect();
        let effective_system_prompt = if init_result.has_session_capability("systemPrompt") {
            system_prompt
        } else {
            None
        };

        // 3-Tier Resume Ladder (each RPC bounded by `session_setup` timeout).
        let mut used_native_resume = false;
        let session_result_res: Result<crate::acp::SessionNewResult> = 'resume: {
            if let Some(aff) = &affinity {
                // Tier 1: session/resume
                if init_result.supports_resume_session() {
                    if let Ok(Ok(res)) = tokio::time::timeout(
                        setup_timeout,
                        client.resume_session(
                            &aff.acp_session_id,
                            &workspace_path,
                            filtered_mcp_servers.clone(),
                        ),
                    )
                    .await
                    {
                        used_native_resume = true;
                        break 'resume Ok(res);
                    }
                }
                // Tier 2: session/load with replay deduplication
                if init_result.supports_load_session() {
                    {
                        let mut map = self.inner.sessions.lock().await;
                        if let Some(sess) = map.get_mut(session_id) {
                            if sess.active_conn_id == Some(conn_id) {
                                sess.replaying_load = true;
                            }
                        }
                    }
                    let load_res = tokio::time::timeout(
                        setup_timeout,
                        client.load_session(
                            &aff.acp_session_id,
                            &workspace_path,
                            filtered_mcp_servers.clone(),
                        ),
                    )
                    .await;
                    {
                        let mut map = self.inner.sessions.lock().await;
                        if let Some(sess) = map.get_mut(session_id) {
                            if sess.active_conn_id == Some(conn_id) {
                                sess.replaying_load = false;
                            }
                        }
                    }
                    if let Ok(Ok(res)) = load_res {
                        used_native_resume = true;
                        break 'resume Ok(res);
                    }
                }
            }
            // Tier 3: fresh session/new + full handoff if prior entries exist
            match tokio::time::timeout(
                setup_timeout,
                client.new_session(
                    &workspace_path,
                    filtered_mcp_servers,
                    effective_system_prompt,
                ),
            )
            .await
            {
                Ok(res) => res,
                Err(_) => Err(AcpdError::Timeout(format!(
                    "{} session/new timed out",
                    manifest.name
                ))),
            }
        };
        let session_result = match session_result_res {
            Ok(res) => res,
            Err(err) => {
                {
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(session_id) {
                        if sess.active_conn_id == Some(conn_id) {
                            sess.active_conn_id = None;
                            sess.replaying_load = false;
                        }
                    }
                }
                client.close().await;
                if let Some(mut child) = connected.child.take() {
                    child.kill_tree().await;
                }
                return Err(err);
            }
        };

        let acp_sid = session_result.session_id.clone();
        let observed_config_options = session_result.config_options.clone();
        let observed_tier = manifest.extract_tier_name(&session_result);
        let observed_native_steer = init_result.supports_native_steer();
        let manifest_bg_tools = manifest.extensions.background_tool_names.clone();
        let mut was_superseded = false;
        let mut superseded_child: Option<crate::process::ManagedChild> = None;
        let mut superseded_guard: Option<super::InFlightTeardownGuard> = None;
        let (pref_model, pref_thought, pref_mode) = {
            let mut map = self.inner.sessions.lock().await;
            let mut prefs = (None, None, None);
            if let Some(sess) = map.get_mut(session_id) {
                if sess.active_conn_id != Some(conn_id) || !owner.matches(sess) {
                    if sess.active_conn_id == Some(conn_id) {
                        sess.active_conn_id = None;
                        sess.replaying_load = false;
                    }
                    was_superseded = true;
                    superseded_child = connected.child.take();
                } else {
                    sess.replaying_load = false;
                    sess.semantic.set_background_tool_names(manifest_bg_tools);
                    let mut ops = sess.state.apply_session_new_with_manifest(
                        &session_result,
                        Some(&manifest),
                        &now_rfc3339(),
                    );
                    if !acp_sid.is_empty() {
                        let current_epoch = sess.state.mainline_epoch;
                        let prev_aff = sess
                            .provider_affinities
                            .get(&agent_id)
                            .filter(|a| {
                                a.acp_session_id == acp_sid
                                    && !a.invalidated
                                    && a.mainline_epoch == current_epoch
                            })
                            .cloned();
                        let synced = prev_aff.as_ref().map(|a| a.synced_entry_count).unwrap_or(0);
                        let synced_id = prev_aff
                            .as_ref()
                            .and_then(|a| a.synced_up_to_entry_id.clone());
                        sess.live_synced_up_to_entry_id = if used_native_resume {
                            synced_id.clone()
                        } else {
                            None
                        };
                        sess.provider_affinities.insert(
                            agent_id.clone(),
                            ProviderAffinityRecord {
                                acp_session_id: acp_sid.clone(),
                                synced_entry_count: synced,
                                branch_id: None,
                                mainline_epoch: current_epoch,
                                synced_up_to_entry_id: synced_id,
                                invalidated: false,
                            },
                        );
                        ops.push(sess.affinities_replace_op());
                    }
                    if sess.bypass_permissions {
                        sess.state.header.current_mode_id = Some(
                            self.inner
                                .config
                                .host_policy
                                .bypass_permissions_mode_id
                                .clone(),
                        );
                    }
                    self.push_ops_and_maybe_flush(sess, ops);
                    if sess.pending_handoff_context.is_none() {
                        if used_native_resume {
                            // Returning provider natively resumed its own ACP session: inject ONLY
                            // the delta turns added by other providers since its last synced turn.
                            sess.pending_handoff_context = delta_handoff_summary;
                        } else {
                            // Fresh session/new (first visit or Tier-3 fallback): inject full history.
                            sess.pending_handoff_context = full_handoff_summary;
                        }
                    }
                    sess.hydrated_fallback_summary = None;
                    sess.unseen_mainline_entry_ids.clear();
                    sess.native_auto_compact_env_injected = injected_native_auto_compact_env;
                    sess.live = Some(LiveAgentHandle {
                        client: client.clone(),
                        init_result,
                        child: connected.child.take(),
                        fork_sinks: std::sync::Arc::new(std::sync::Mutex::new(
                            std::collections::HashMap::new(),
                        )),
                    });
                    prefs = (
                        sess.preferred_model_id.take(),
                        sess.preferred_thought_level.take(),
                        sess.preferred_mode_id.take(),
                    );
                }
            } else {
                was_superseded = true;
                superseded_child = connected.child.take();
            }
            if was_superseded && superseded_child.is_some() {
                superseded_guard = Some(self.begin_in_flight_teardown());
            }
            prefs
        };
        if was_superseded {
            let _guard = superseded_guard;
            client.close().await;
            if let Some(mut child) = superseded_child.or_else(|| connected.child.take()) {
                child.kill_tree().await;
            }
            return Err(AcpdError::Protocol(
                "session connection superseded during setup".to_string(),
            ));
        }

        // Lazily hydrate AgentDescriptor capabilities from live ACP sessions so headless
        // `acpd-daemon` nodes advertise real models/effort/modes/steer with zero startup spawn cost.
        if self
            .cache_agent_capabilities(
                &agent_id,
                &observed_config_options,
                None,
                observed_tier,
                None,
                Some(observed_native_steer),
            )
            .await
        {
            self.emit(self.build_incremental_inventory_envelope().await);
        }

        // Apply any initial or cold-session preferences (model -> thought_level -> mode)
        // onto the newly connected ACP session before the first prompt executes.
        if !acp_sid.is_empty()
            && (pref_model.is_some() || pref_thought.is_some() || pref_mode.is_some())
        {
            self.apply_initial_session_preferences(
                session_id,
                &client,
                &acp_sid,
                &manifest,
                pref_model,
                pref_thought,
                pref_mode,
            )
            .await;
        }

        Ok((client, acp_sid))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn apply_initial_session_preferences(
        &self,
        session_id: &str,
        client: &AcpClient,
        acp_sid: &str,
        manifest: &ProviderManifest,
        pref_model: Option<String>,
        pref_thought: Option<String>,
        pref_mode: Option<String>,
    ) {
        let targets = [
            (AgentConfigSlot::Model, "model", pref_model),
            (AgentConfigSlot::ThoughtLevel, "thought", pref_thought),
            (AgentConfigSlot::Mode, "mode", pref_mode),
        ];
        for (slot, slot_label, desired_opt) in targets {
            let Some(desired) = desired_opt else {
                continue;
            };
            if slot == AgentConfigSlot::Mode
                && desired == self.inner.config.host_policy.bypass_permissions_mode_id
            {
                continue;
            }
            let resolved_id_and_current = {
                let map = self.inner.sessions.lock().await;
                map.get(session_id).and_then(|sess| {
                    manifest
                        .find_option_for_slot(&sess.state.config_options, slot)
                        .map(|opt| (opt.id.clone(), opt.current_value.clone()))
                })
            };
            let (config_id, current_val) = match resolved_id_and_current {
                Some((id, cur)) => (id, cur),
                None if slot == AgentConfigSlot::Model => ("model".to_string(), String::new()),
                None if slot == AgentConfigSlot::Mode => ("mode".to_string(), String::new()),
                None => continue,
            };
            if !current_val.is_empty() && current_val == desired {
                continue;
            }
            let rpc_timeout = self.inner.config.runtime.timeouts.control_rpc;
            let set_res = match tokio::time::timeout(
                rpc_timeout,
                client.set_config_option(acp_sid, &config_id, &desired),
            )
            .await
            {
                Ok(r) => r,
                Err(_) => {
                    debug!(
                        session_id,
                        slot = slot_label,
                        "Initial preference set_config_option timed out"
                    );
                    continue;
                }
            };
            match set_res {
                Ok(res) => {
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(session_id) {
                        let now = now_rfc3339();
                        let ops = sess.state.apply_update_with_slots(
                            &crate::acp::ParsedSessionUpdate::ConfigOptionUpdate {
                                config_options: res.config_options,
                            },
                            &manifest.config_slots,
                            &now,
                        );
                        self.push_ops_and_maybe_flush(sess, ops);
                    }
                }
                Err(err) if err.is_method_not_found() => {
                    let legacy = if slot == AgentConfigSlot::Model {
                        match tokio::time::timeout(rpc_timeout, client.set_model(acp_sid, &desired))
                            .await
                        {
                            Ok(r) => r,
                            Err(_) => Err(AcpdError::Timeout(
                                "initial set_model timed out".to_string(),
                            )),
                        }
                    } else if slot == AgentConfigSlot::Mode {
                        match tokio::time::timeout(rpc_timeout, client.set_mode(acp_sid, &desired))
                            .await
                        {
                            Ok(r) => r,
                            Err(_) => {
                                Err(AcpdError::Timeout("initial set_mode timed out".to_string()))
                            }
                        }
                    } else {
                        Err(err)
                    };
                    if let Err(lerr) = legacy {
                        debug!(session_id, slot = slot_label, error = %lerr, "Initial preference legacy fallback failed");
                    }
                }
                Err(err) => {
                    debug!(session_id, slot = slot_label, error = %err, "Initial preference apply failed");
                }
            }
        }
    }

    pub(super) fn spawn_peer_event_pump(
        &self,
        session_id: String,
        conn_id: Option<u64>,
        manifest: ProviderManifest,
        mut events: mpsc::Receiver<PeerEvent>,
    ) {
        let engine = self.clone();
        tokio::spawn(async move {
            let mut agy_subagent_correlator = crate::providers::agy::AgySubagentCorrelator::new();
            let mut agy_correlator_seeded = false;
            let mut last_seen_turn_gen: u64 = 0;
            while let Some(ev) = events.recv().await {
                match ev {
                    PeerEvent::Notification { method, params } => {
                        if manifest.is_session_update_notification(&method) {
                            let Some(val) = params else { continue };
                            let Ok(notif) =
                                serde_json::from_value::<SessionUpdateNotification>(val)
                            else {
                                continue;
                            };
                            let mut parsed = parse_session_update(&notif.update);
                            // Normalize Antigravity's flat-stream `<uuid>:call_...` subagent
                            // tool calls inside the provider boundary (`PLG-25`).
                            if manifest.provider_kind == crate::hub::AgentProviderKind::Antigravity
                            {
                                crate::providers::agy::normalize_flat_subagent_update(&mut parsed);
                            }
                            type BoundaryCancelTarget = (
                                AcpClient,
                                String,
                                Option<tokio::sync::oneshot::Sender<TurnInterrupt>>,
                                Vec<super::PendingApprovalEntry>,
                            );
                            let mut boundary_cancel: Option<(
                                AcpClient,
                                String,
                                Option<tokio::sync::oneshot::Sender<TurnInterrupt>>,
                            )> = None;
                            let mut boundary_cancel_with_approvals: Option<BoundaryCancelTarget> =
                                None;
                            let mut schedule_bg_yield: Option<(u64, u64)> = None;
                            let mut schedule_compact_grace: Option<u64> = None;
                            {
                                let mut map = engine.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    if let Some(expected_cid) = conn_id {
                                        if sess.active_conn_id != Some(expected_cid) {
                                            continue;
                                        }
                                    }
                                    // Standard ACP Subagent Sessions routing (`PLG-24`):
                                    // Isolate updates carrying a child `sessionId` distinct from
                                    // the live mainline `acp_session_id` so child thoughts, prose,
                                    // usage, plans, and turn boundaries never pollute parent state.
                                    // Gated on `sess.live.is_some()` so early notifications during
                                    // Tier-3 `session/new` reconnect before `apply_session_new`
                                    // are never misrouted against a stale `acp_session_id` (`P1-2`).
                                    let notif_sid = notif.session_id.trim();
                                    let is_child_subagent_stream = sess.live.is_some()
                                        && !notif_sid.is_empty()
                                        && sess.state.acp_session_id.as_deref().is_some_and(
                                            |main_sid| {
                                                let main_sid = main_sid.trim();
                                                !main_sid.is_empty() && main_sid != notif_sid
                                            },
                                        );
                                    if is_child_subagent_stream {
                                        match &mut parsed {
                                            crate::acp::ParsedSessionUpdate::AgentThoughtChunk { .. }
                                            | crate::acp::ParsedSessionUpdate::AgentMessageChunk { .. }
                                            | crate::acp::ParsedSessionUpdate::ToolCall { .. }
                                            | crate::acp::ParsedSessionUpdate::ToolCallUpdate { .. } => {
                                                parsed.attach_child_subagent_id(notif_sid);
                                            }
                                            crate::acp::ParsedSessionUpdate::SubagentUpdate {
                                                session_id: inner_sid,
                                                ..
                                            } => {
                                                if inner_sid.trim().is_empty() {
                                                    *inner_sid = notif_sid.to_string();
                                                }
                                            }
                                            crate::acp::ParsedSessionUpdate::SessionMessage { .. }
                                            | crate::acp::ParsedSessionUpdate::SessionMessageChunk { .. } => {}
                                            _ => {
                                                continue;
                                            }
                                        }
                                    }
                                    // During Tier-2 `session/load`, suppress replayed chat entries and
                                    // subagent lifecycle replays while still accepting metadata/config.
                                    if sess.replaying_load
                                        && matches!(
                                            parsed,
                                            crate::acp::ParsedSessionUpdate::AgentMessageChunk { .. }
                                                | crate::acp::ParsedSessionUpdate::AgentThoughtChunk { .. }
                                                | crate::acp::ParsedSessionUpdate::ToolCall { .. }
                                                | crate::acp::ParsedSessionUpdate::ToolCallUpdate { .. }
                                                | crate::acp::ParsedSessionUpdate::SubagentUpdate { .. }
                                                | crate::acp::ParsedSessionUpdate::SubagentActivity { .. }
                                        )
                                    {
                                        continue;
                                    }
                                    let agy_subagent_meta = if manifest.provider_kind
                                        == crate::hub::AgentProviderKind::Antigravity
                                        && matches!(
                                            parsed,
                                            crate::acp::ParsedSessionUpdate::ToolCall { .. }
                                                | crate::acp::ParsedSessionUpdate::ToolCallUpdate { .. }
                                        ) {
                                        if !agy_correlator_seeded {
                                            agy_subagent_correlator.seed_known_subagents(
                                                sess.state.subagents.iter().map(|s| s.id.as_str()),
                                            );
                                            last_seen_turn_gen = sess.active_turn_gen;
                                            agy_correlator_seeded = true;
                                        } else if sess.active_turn_gen != last_seen_turn_gen {
                                            if !sess.state.subagents.iter().any(|s| {
                                                s.status == crate::hub::SubagentStatus::Running
                                            }) {
                                                agy_subagent_correlator.clear_pending();
                                            }
                                            last_seen_turn_gen = sess.active_turn_gen;
                                        }
                                        agy_subagent_correlator.correlate_update(&parsed)
                                    } else {
                                        None
                                    };
                                    sess.last_update_tick = sess.last_update_tick.wrapping_add(1);
                                    if let crate::acp::ParsedSessionUpdate::UsageUpdate {
                                        turn_usage: Some(ref tu),
                                        ..
                                    } = parsed
                                    {
                                        sess.last_step_turn_usage = Some(tu.clone());
                                    }
                                    let now = now_rfc3339();
                                    let now_inst = std::time::Instant::now();
                                    let mut ops = Vec::new();
                                    // Track segment-level streaming TPS & tool pauses prior to coalescer (`ADR 0004`).
                                    let telemetry_cfg = &engine.inner.config.runtime.telemetry;
                                    match &parsed {
                                        crate::acp::ParsedSessionUpdate::AgentThoughtChunk {
                                            text,
                                            subagent_id: None,
                                            ..
                                        }
                                        | crate::acp::ParsedSessionUpdate::AgentMessageChunk {
                                            text,
                                            subagent_id: None,
                                            ..
                                        } if !sess.compacting => {
                                            if let Some(live_tps) = sess.telemetry.on_stream_chunk(
                                                now_inst,
                                                text,
                                                telemetry_cfg,
                                            ) {
                                                sess.state.usage.live_tps = Some(live_tps);
                                                ops.push(TranscriptDeltaOp::UsageUpdate {
                                                    usage: sess.state.usage.clone(),
                                                });
                                            }
                                        }
                                        crate::acp::ParsedSessionUpdate::ToolCall {
                                            tool_call_id,
                                            status,
                                            is_background_meta,
                                            subagent_id: None,
                                            ..
                                        } if !sess.compacting => {
                                            if !*is_background_meta {
                                                match status {
                                                    crate::acp::ToolCallStatus::Pending
                                                    | crate::acp::ToolCallStatus::InProgress => {
                                                        sess.telemetry
                                                            .on_tool_start(now_inst, tool_call_id);
                                                    }
                                                    crate::acp::ToolCallStatus::Completed
                                                    | crate::acp::ToolCallStatus::Failed => {
                                                        sess.telemetry
                                                            .on_tool_end(now_inst, tool_call_id);
                                                    }
                                                }
                                            }
                                        }
                                        crate::acp::ParsedSessionUpdate::ToolCallUpdate {
                                            tool_call_id,
                                            status: Some(status),
                                            is_background_meta,
                                            subagent_id: None,
                                            ..
                                        } if !sess.compacting => {
                                            if !*is_background_meta {
                                                match status {
                                                    crate::acp::ToolCallStatus::Pending
                                                    | crate::acp::ToolCallStatus::InProgress => {
                                                        sess.telemetry
                                                            .on_tool_start(now_inst, tool_call_id);
                                                    }
                                                    crate::acp::ToolCallStatus::Completed
                                                    | crate::acp::ToolCallStatus::Failed => {
                                                        sess.telemetry
                                                            .on_tool_end(now_inst, tool_call_id);
                                                    }
                                                }
                                            }
                                        }
                                        crate::acp::ParsedSessionUpdate::UsageUpdate {
                                            effective_limit: Some(limit),
                                            ..
                                        } => {
                                            sess.upstream_effective_compact_limit = Some(*limit);
                                        }
                                        _ => {}
                                    }
                                    // Proactive background-timer wakeup: if the foreground turn had
                                    // yielded cleanly to `Idle` while a detached `session/prompt`
                                    // waited on background tasks, wake the session cleanly back to
                                    // `Running` as soon as the agent streams new output/thoughts/tools.
                                    if !sess.compacting
                                        && sess.state.header.status == SessionStatus::Idle
                                        && sess.detached_bg_wait_gen.is_some()
                                        && parsed.subagent_id().is_none()
                                        && matches!(
                                            parsed,
                                            crate::acp::ParsedSessionUpdate::AgentMessageChunk { .. }
                                                | crate::acp::ParsedSessionUpdate::AgentThoughtChunk { .. }
                                                | crate::acp::ParsedSessionUpdate::ToolCall { .. }
                                        )
                                    {
                                        let next_act = match parsed {
                                            crate::acp::ParsedSessionUpdate::AgentThoughtChunk { .. } => {
                                                AgentActivityState::Thinking
                                            }
                                            crate::acp::ParsedSessionUpdate::AgentMessageChunk { .. } => {
                                                AgentActivityState::Talking
                                            }
                                            _ => AgentActivityState::Working,
                                        };
                                        sess.state.header.status = SessionStatus::Running;
                                        sess.state.header.activity_state = next_act;
                                        ops.push(TranscriptDeltaOp::StatusUpdate {
                                            status: SessionStatus::Running,
                                            activity_state: next_act,
                                            detail: None,
                                            last_stop_reason: None,
                                        });
                                    }
                                    let is_inflated_compaction_usage = sess.compacting
                                        && matches!(
                                            &parsed,
                                            crate::acp::ParsedSessionUpdate::UsageUpdate {
                                                used,
                                                ..
                                            } if {
                                                let baseline = sess
                                                    .compaction_tokens_before
                                                    .unwrap_or(sess.state.usage.context_used);
                                                baseline > 0 && *used >= baseline
                                            }
                                        );
                                    let is_compaction_fallback_stream = sess.compacting
                                        && parsed.subagent_id().is_none()
                                        && matches!(
                                            &parsed,
                                            crate::acp::ParsedSessionUpdate::AgentMessageChunk { .. }
                                                | crate::acp::ParsedSessionUpdate::AgentThoughtChunk { .. }
                                        );
                                    if is_compaction_fallback_stream {
                                        if let crate::acp::ParsedSessionUpdate::AgentMessageChunk {
                                            text,
                                            ..
                                        } = &parsed
                                        {
                                            sess.compaction_summary_buf.push_str(text);
                                        }
                                    } else if is_inflated_compaction_usage {
                                        if let crate::acp::ParsedSessionUpdate::UsageUpdate {
                                            size,
                                            cost_amount,
                                            cost_currency,
                                            effective_limit,
                                            ..
                                        } = &parsed
                                        {
                                            let mut meta_changed = false;
                                            if *size > 0 && sess.state.usage.context_size != *size {
                                                sess.state.usage.context_size = *size;
                                                meta_changed = true;
                                            }
                                            if cost_amount.is_some()
                                                && sess.state.usage.cost_amount != *cost_amount
                                            {
                                                sess.state.usage.cost_amount = *cost_amount;
                                                meta_changed = true;
                                            }
                                            if cost_currency.is_some()
                                                && sess.state.usage.cost_currency != *cost_currency
                                            {
                                                sess.state.usage.cost_currency =
                                                    cost_currency.clone();
                                                meta_changed = true;
                                            }
                                            if effective_limit.is_some()
                                                && sess.state.usage.effective_compact_limit
                                                    != *effective_limit
                                            {
                                                sess.state.usage.effective_compact_limit =
                                                    *effective_limit;
                                                meta_changed = true;
                                            }
                                            if meta_changed {
                                                ops.push(TranscriptDeltaOp::UsageUpdate {
                                                    usage: sess.state.usage.clone(),
                                                });
                                            }
                                        }
                                    } else {
                                        ops.extend(sess.state.apply_update_with_slots(
                                            &parsed,
                                            &manifest.config_slots,
                                            &now,
                                        ));
                                        if let Some(meta) = agy_subagent_meta {
                                            if let Some(sub_op) =
                                                sess.state.apply_inferred_subagent_metadata(
                                                    &meta.subagent_id,
                                                    meta.title.as_deref(),
                                                    meta.description.as_deref(),
                                                    meta.parent_tool_call_id.as_deref(),
                                                    &now,
                                                )
                                            {
                                                ops.push(sub_op);
                                            }
                                        }
                                    }
                                    if matches!(
                                        parsed,
                                        crate::acp::ParsedSessionUpdate::UsageUpdate { .. }
                                    ) {
                                        let resolved = sess
                                            .compaction_policy
                                            .resolve_effective_limit(sess.state.usage.context_size)
                                            .or(sess.upstream_effective_compact_limit);
                                        if sess.state.usage.effective_compact_limit != resolved {
                                            sess.state.usage.effective_compact_limit = resolved;
                                            ops.push(TranscriptDeltaOp::UsageUpdate {
                                                usage: sess.state.usage.clone(),
                                            });
                                        }
                                        // Track 2 mid-turn auto-compaction (`ADR 0004 v2`):
                                        // Reuse `ToolBoundaryReached` when no Track 1 native env
                                        // override is active on this connection and the provider
                                        // does not rewind cancelled turns (`_meta.cancelRewind`).
                                        if let Some(limit) = sess
                                            .compaction_policy
                                            .resolve_effective_limit(sess.state.usage.context_size)
                                        {
                                            if !sess.state.usage.context_usage_pending_refresh
                                                && sess.state.usage.context_used < limit
                                            {
                                                sess.mid_turn_auto_compact_streak = 0;
                                            } else if sess.state.header.status
                                                == SessionStatus::Running
                                                && !sess.state.is_host_maintenance_turn_active()
                                                && !sess.compacting
                                                && !sess.auto_compact_halted
                                                && sess.pending_compaction.is_none()
                                                && sess.steer_phase == SteerPhase::Idle
                                                && sess.steer_buffer.is_empty()
                                                && sess.compaction_policy.post_turn_auto_compact
                                                && !sess.native_auto_compact_env_injected
                                                && !sess.live.as_ref().is_some_and(|l| {
                                                    l.init_result.supports_cancel_rewind()
                                                })
                                                && sess.mid_turn_auto_compact_streak
                                                    < MAX_MID_TURN_AUTO_COMPACT_STREAK
                                                && sess.last_auto_compacted_context_used
                                                    != Some(sess.state.usage.context_used)
                                            {
                                                if !sess.semantic.has_active_foreground_tools() {
                                                    if sess.live.is_some()
                                                        && sess.state.acp_session_id.is_some()
                                                    {
                                                        sess.pending_compaction =
                                                            Some(PendingBoundaryCompaction {
                                                                instructions: None,
                                                                trigger:
                                                                    crate::acp::CompactionTrigger::Auto,
                                                                auto_continue: true,
                                                                cancelling: false,
                                                            });
                                                        schedule_compact_grace =
                                                            Some(sess.active_turn_gen);
                                                    }
                                                } else {
                                                    sess.pending_compaction =
                                                        Some(PendingBoundaryCompaction {
                                                            instructions: None,
                                                            trigger:
                                                                crate::acp::CompactionTrigger::Auto,
                                                            auto_continue: true,
                                                            cancelling: false,
                                                        });
                                                }
                                            }
                                        }
                                    }
                                    let semantic_events = if is_compaction_fallback_stream {
                                        Vec::new()
                                    } else {
                                        sess.semantic.observe_update(&parsed, &now)
                                    };
                                    if sess.semantic.take_background_dirty() {
                                        ops.push(sess.background_tasks_replace_op());
                                    }
                                    let reached_boundary = semantic_events.iter().any(|ev| {
                                        matches!(ev, SemanticEvent::ToolBoundaryReached { .. })
                                    });
                                    if reached_boundary
                                        && sess.steer_phase == SteerPhase::AwaitingToolBoundary
                                        && !sess.steer_buffer.is_empty()
                                    {
                                        sess.steer_phase = SteerPhase::Cancelling;
                                        ops.push(sess.steer_state_update_op());
                                        if let (Some(live), Some(acp_sid)) =
                                            (sess.live.as_ref(), sess.state.acp_session_id.clone())
                                        {
                                            boundary_cancel = Some((
                                                live.client.clone(),
                                                acp_sid,
                                                sess.active_turn_cancel.take(),
                                            ));
                                        }
                                    } else if reached_boundary {
                                        if let Some(pending) = sess.pending_compaction.as_mut() {
                                            if !pending.cancelling {
                                                if let (Some(live), Some(acp_sid)) = (
                                                    sess.live.as_ref(),
                                                    sess.state.acp_session_id.clone(),
                                                ) {
                                                    pending.cancelling = true;
                                                    boundary_cancel = Some((
                                                        live.client.clone(),
                                                        acp_sid,
                                                        sess.active_turn_cancel.take(),
                                                    ));
                                                }
                                            }
                                        }
                                    }
                                    if boundary_cancel.is_some() {
                                        sess.foreground_yield_tx = None;
                                    }
                                    let bg_wait_candidate = semantic_events.iter().any(|ev| {
                                        matches!(ev, SemanticEvent::BackgroundWaitCandidate { .. })
                                    });
                                    if bg_wait_candidate
                                        && boundary_cancel.is_none()
                                        && matches!(
                                            sess.state.header.status,
                                            SessionStatus::Running | SessionStatus::Connecting
                                        )
                                        && sess.foreground_yield_tx.is_some()
                                    {
                                        schedule_bg_yield =
                                            Some((sess.active_turn_gen, sess.last_update_tick));
                                    }
                                    let drained_boundary_approvals = if boundary_cancel.is_some() {
                                        engine
                                            .drain_approvals_for_interrupt_under_sessions_lock(
                                                &session_id,
                                                sess,
                                                &mut ops,
                                            )
                                            .await
                                    } else {
                                        Vec::new()
                                    };
                                    engine.push_ops_and_maybe_flush(sess, ops);
                                    if let Some((client, acp_sid, tx)) = boundary_cancel.take() {
                                        boundary_cancel_with_approvals =
                                            Some((client, acp_sid, tx, drained_boundary_approvals));
                                    }
                                }
                            }
                            if let Some((expected_gen, expected_tick)) = schedule_bg_yield {
                                let engine_yield = engine.clone();
                                let sid_yield = session_id.clone();
                                let yield_debounce = engine
                                    .inner
                                    .config
                                    .runtime
                                    .timeouts
                                    .background_yield_debounce;
                                tokio::spawn(async move {
                                    tokio::time::sleep(yield_debounce).await;
                                    let mut map = engine_yield.inner.sessions.lock().await;
                                    if let Some(sess) = map.get_mut(&sid_yield) {
                                        if sess.active_turn_gen == expected_gen
                                            && sess.last_update_tick == expected_tick
                                            && matches!(
                                                sess.state.header.status,
                                                SessionStatus::Running | SessionStatus::Connecting
                                            )
                                            && !sess.semantic.has_active_foreground_tools()
                                            && sess.semantic.active_agent_background_count() > 0
                                        {
                                            if let Some(tx) = sess.foreground_yield_tx.take() {
                                                let _ = tx.send(());
                                            }
                                        }
                                    }
                                });
                            }
                            if let Some(expected_gen) = schedule_compact_grace {
                                let engine_compact = engine.clone();
                                let sid_compact = session_id.clone();
                                let grace = engine
                                    .inner
                                    .config
                                    .runtime
                                    .timeouts
                                    .mid_turn_auto_compact_grace;
                                tokio::spawn(async move {
                                    tokio::time::sleep(grace).await;
                                    let cancel_target = {
                                        let mut map = engine_compact.inner.sessions.lock().await;
                                        if let Some(sess) = map.get_mut(&sid_compact) {
                                            if sess.active_turn_gen == expected_gen
                                                && sess.state.header.status
                                                    == SessionStatus::Running
                                                && !sess.compacting
                                                && !sess.auto_compact_halted
                                                && !sess.semantic.has_active_foreground_tools()
                                                && sess.steer_phase == SteerPhase::Idle
                                                && sess.steer_buffer.is_empty()
                                                && sess
                                                    .pending_compaction
                                                    .as_ref()
                                                    .is_some_and(|p| !p.cancelling)
                                            {
                                                if let (Some(live), Some(acp_sid)) = (
                                                    sess.live.as_ref(),
                                                    sess.state.acp_session_id.clone(),
                                                ) {
                                                    let client = live.client.clone();
                                                    let turn_cancel_tx =
                                                        sess.active_turn_cancel.take();
                                                    if let Some(pending) =
                                                        sess.pending_compaction.as_mut()
                                                    {
                                                        pending.cancelling = true;
                                                    }
                                                    let mut ops = Vec::new();
                                                    let drained_approvals = engine_compact
                                                        .drain_approvals_for_interrupt_under_sessions_lock(
                                                            &sid_compact,
                                                            sess,
                                                            &mut ops,
                                                        )
                                                        .await;
                                                    if !ops.is_empty() {
                                                        engine_compact
                                                            .push_ops_and_maybe_flush(sess, ops);
                                                    }
                                                    Some((
                                                        client,
                                                        acp_sid,
                                                        turn_cancel_tx,
                                                        drained_approvals,
                                                    ))
                                                } else {
                                                    None
                                                }
                                            } else {
                                                None
                                            }
                                        } else {
                                            None
                                        }
                                    };
                                    if let Some((
                                        client,
                                        acp_sid,
                                        turn_cancel_tx,
                                        drained_approvals,
                                    )) = cancel_target
                                    {
                                        if !drained_approvals.is_empty() {
                                            engine_compact
                                                .finish_cancelled_approvals(drained_approvals)
                                                .await;
                                        }
                                        let cancel_grace = engine_compact
                                            .inner
                                            .config
                                            .runtime
                                            .timeouts
                                            .cancel_grace;
                                        let _ = tokio::time::timeout(
                                            cancel_grace,
                                            client.cancel(&acp_sid),
                                        )
                                        .await;
                                        if let Some(tx) = turn_cancel_tx {
                                            let _ = tx.send(TurnInterrupt::ForceSteer);
                                        }
                                    }
                                });
                            }
                            if let Some((
                                client,
                                acp_sid,
                                turn_cancel_tx,
                                drained_boundary_approvals,
                            )) = boundary_cancel_with_approvals
                            {
                                if !drained_boundary_approvals.is_empty() {
                                    engine
                                        .finish_cancelled_approvals(drained_boundary_approvals)
                                        .await;
                                }
                                let cancel_grace =
                                    engine.inner.config.runtime.timeouts.cancel_grace;
                                let _ = tokio::time::timeout(cancel_grace, client.cancel(&acp_sid))
                                    .await;
                                if let Some(tx) = turn_cancel_tx {
                                    let _ = tx.send(TurnInterrupt::ForceSteer);
                                }
                            }
                        }
                    }
                    PeerEvent::IncomingRequest(req) => {
                        if let Some(expected_cid) = conn_id {
                            let still_active = {
                                let map = engine.inner.sessions.lock().await;
                                map.get(&session_id)
                                    .is_some_and(|s| s.active_conn_id == Some(expected_cid))
                            };
                            if !still_active {
                                continue;
                            }
                        }
                        let engine_req = engine.clone();
                        let sid_req = session_id.clone();
                        tokio::spawn(async move {
                            engine_req
                                .handle_agent_incoming_request(&sid_req, conn_id, req)
                                .await;
                        });
                    }
                    PeerEvent::ProtocolError(msg) => {
                        warn!(session_id = %session_id, error = %msg, "ACP protocol error");
                    }
                    PeerEvent::Closed => {
                        let mut settled_conn = false;
                        let mut drained_approvals = Vec::new();
                        let mut child_completed = None;
                        let mut eof_detached = super::DetachedTeardown::empty();
                        {
                            let mut map = engine.inner.sessions.lock().await;
                            if let Some(sess) = map.get_mut(&session_id) {
                                if let Some(expected_cid) = conn_id {
                                    if sess.active_conn_id != Some(expected_cid) {
                                        // Stale EOF from a previously detached/superseded transport:
                                        // ignore completely so we never clobber a newer connection or
                                        // wipe an active `steer_buffer`.
                                        break;
                                    }
                                }
                                if sess.compacting
                                    && sess.active_compaction_gen.is_some()
                                    && matches!(
                                        sess.compaction_interrupted,
                                        Some(
                                            CompactionInterrupt::UserCancelled
                                                | CompactionInterrupt::ForceSteer
                                        )
                                    )
                                {
                                    // Compaction was already explicitly interrupted (`UserCancelled`
                                    // or `ForceSteer`) and upstream closed the stream on
                                    // `session/cancel`: detach the dead handle here and yield
                                    // terminal settlement to `finish_compaction_settlement` (already
                                    // waking via `fail_all_pending` + `active_compaction_cancel`)
                                    // so both lock-acquisition orders deterministically settle
                                    // `Cancelled`, preserve `steer_buffer` on `ForceSteer`, and
                                    // avoid false `Error` / `Failed` classification.
                                    let detached = engine.track_detached_live(sess.detach_live());
                                    sess.state.acp_session_id = None;
                                    let _ = sess.semantic.on_agent_disconnected();
                                    if sess.semantic.take_background_dirty() {
                                        let op = sess.background_tasks_replace_op();
                                        engine.emit_ops_immediately(&session_id, sess, vec![op]);
                                    }
                                    drop(map);
                                    detached.finish().await;
                                    break;
                                }
                                settled_conn = true;
                                eof_detached = engine.track_detached_live(sess.detach_live());
                                sess.state.header.has_pending_permission = false;
                                sess.state.header.has_pending_question = false;
                                // Drain approvals atomically under the canonical `sessions -> approvals`
                                // lock order so a newly started post-EOF turn cannot have its approval
                                // cancelled by this stale EOF handler.
                                drained_approvals = engine
                                    .drain_pending_approvals_under_sessions_lock(&session_id)
                                    .await;
                                // Unconditionally interrupt & clear any in-flight compaction or
                                // prompt turn on peer EOF/disconnect; never rely on an async
                                // task that may itself be wedged on a half-open future to
                                // release exclusive locks.
                                if let Some(tx) = sess.active_compaction_cancel.take() {
                                    let _ = tx.send(CompactionInterrupt::PeerClosed);
                                }
                                if let Some(tx) = sess.active_turn_cancel.take() {
                                    let _ = tx.send(TurnInterrupt::PeerClosed);
                                }
                                let was_compacting = sess.compacting
                                    || sess.active_compaction_gen.is_some()
                                    || sess.state.usage.compaction_in_progress;
                                sess.telemetry.reset();
                                sess.pending_compaction = None;
                                sess.native_auto_compact_env_injected = false;
                                sess.mid_turn_auto_compact_streak = 0;
                                sess.compacting = false;
                                sess.compaction_started = false;
                                sess.compaction_interrupted = None;
                                sess.active_compaction_gen = None;
                                sess.compaction_summary_buf.clear();
                                sess.compaction_tokens_before = None;
                                sess.state.usage.compaction_in_progress = false;
                                let had_live_tps = sess.state.usage.live_tps.take().is_some();
                                let had_detached_bg_wait = sess.detached_bg_wait_gen.is_some();
                                sess.foreground_yield_tx = None;
                                sess.detached_bg_wait_gen = None;
                                sess.state.acp_session_id = None;
                                let _ = sess.semantic.on_agent_disconnected();
                                let bg_dirty = sess.semantic.take_background_dirty();
                                let steer_was_active = sess.steer_phase != SteerPhase::Idle
                                    || !sess.steer_buffer.is_empty();
                                if steer_was_active {
                                    sess.steer_buffer.clear();
                                    sess.steer_phase = SteerPhase::Idle;
                                }
                                let was_busy = matches!(
                                    sess.state.header.status,
                                    SessionStatus::Running
                                        | SessionStatus::Connecting
                                        | SessionStatus::NeedsPermission
                                );
                                if was_busy || had_detached_bg_wait {
                                    // Invalidate any in-flight foreground/detached turn generation
                                    // so late task wakes (including a buffered `end_turn` racing
                                    // EOF) can never clobber post-EOF state.
                                    sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
                                    sess.cancel_before_turn_start = false;
                                }
                                if was_busy || was_compacting || had_detached_bg_wait {
                                    let now = now_rfc3339();
                                    child_completed = engine.take_child_completed_event(
                                        sess,
                                        crate::hub::ChildCompletionStatus::Failed,
                                        Some("Agent connection closed unexpectedly."),
                                        &now,
                                    );
                                }
                                if was_busy || was_compacting {
                                    let now = now_rfc3339();
                                    let touch_updated_at =
                                        sess.state.should_touch_activity_timestamp();
                                    let mut ops = sess.state.finalize_all_open_entries(
                                        &now,
                                        crate::acp::ToolCallStatus::Failed,
                                    );
                                    sess.state.header.status = SessionStatus::Error;
                                    sess.state.header.activity_state = AgentActivityState::Error;
                                    if touch_updated_at {
                                        sess.state.header.updated_at = Some(now);
                                    }
                                    ops.push(TranscriptDeltaOp::StatusUpdate {
                                        status: SessionStatus::Error,
                                        activity_state: AgentActivityState::Error,
                                        detail: Some(
                                            "Agent connection closed unexpectedly.".to_string(),
                                        ),
                                        last_stop_reason: None,
                                    });
                                    if was_compacting || had_live_tps {
                                        ops.push(TranscriptDeltaOp::UsageUpdate {
                                            usage: sess.state.usage.clone(),
                                        });
                                    }
                                    if bg_dirty {
                                        ops.push(sess.background_tasks_replace_op());
                                    }
                                    if steer_was_active {
                                        ops.push(sess.steer_state_update_op());
                                    }
                                    if !sess.queued_prompts.is_empty() && !sess.is_queue_paused {
                                        sess.is_queue_paused = true;
                                        sess.queue_pause_reason = Some("error".to_string());
                                        ops.push(sess.queue_replace_op());
                                    }
                                    engine.push_ops_and_maybe_flush(sess, ops);
                                    if let Some(batch) =
                                        sess.coalescer.flush(&session_id, sess.state.next_seq())
                                    {
                                        sess.delta_ring.push(batch.clone());
                                        engine.emit_delta(batch);
                                    }
                                } else {
                                    sess.state.clear_active_turn_meta();
                                    let now = now_rfc3339();
                                    let sub_op = sess.state.settle_all_running_subagents(
                                        crate::hub::SubagentStatus::Failed,
                                        true,
                                        &now,
                                    );
                                    if bg_dirty || steer_was_active || sub_op.is_some() {
                                        let mut ops = Vec::new();
                                        if let Some(op) = sub_op {
                                            ops.push(op);
                                        }
                                        if bg_dirty {
                                            ops.push(sess.background_tasks_replace_op());
                                        }
                                        if steer_was_active {
                                            ops.push(sess.steer_state_update_op());
                                        }
                                        engine.push_ops_and_maybe_flush(sess, ops);
                                        if let Some(batch) =
                                            sess.coalescer.flush(&session_id, sess.state.next_seq())
                                        {
                                            sess.delta_ring.push(batch.clone());
                                            engine.emit_delta(batch);
                                        }
                                    }
                                }
                            }
                        }
                        if !drained_approvals.is_empty() {
                            engine.finish_cancelled_approvals(drained_approvals).await;
                        }
                        if settled_conn {
                            engine.cancel_pending_hooks_for_session(&session_id).await;
                        }
                        eof_detached.finish().await;
                        if let Some(ev) = child_completed {
                            engine.emit_and_deliver_child_completed(ev).await;
                        }
                        break;
                    }
                    PeerEvent::WireLog(_) => {}
                }
            }
        });
    }
}
