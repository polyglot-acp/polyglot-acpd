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

use super::inventory::{is_mode_config_option, is_model_config_option, is_thought_config_option};
use super::session::build_handoff_summary;
use super::{
    AcpdEngine, LiveAgentHandle, PendingBoundaryCompaction, MAX_MID_TURN_AUTO_COMPACT_STREAK,
};

impl AcpdEngine {
    /// Ensures a live ACP subprocess + session exists for `session_id`, executing the 3-tier cold
    /// resume waterfall without any database dependency:
    /// 1. `session/resume`
    /// 2. `session/load` (with replay dedup)
    /// 3. `session/new` (with handoff context fallback)
    pub(super) async fn ensure_connected(&self, session_id: &str) -> Result<(AcpClient, String)> {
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
            // Build active canonical mainline history strictly excluding detached entries,
            // side-branch entries, and the current turn's just-appended UserPrompt so the
            // active prompt never echoes itself (even when a side branch streams concurrently).
            let mut prior_mainline: Vec<TranscriptEntry> = sess
                .state
                .entries
                .iter()
                .filter(|e| {
                    !crate::reducer::entry_is_detached(e)
                        && crate::reducer::entry_branch_id(e).is_none()
                })
                .cloned()
                .collect();
            if matches!(
                prior_mainline.last(),
                Some(TranscriptEntry::UserPrompt { .. })
            ) {
                prior_mainline.pop();
            }

            if let (Some(live), Some(acp_sid)) = (&sess.live, &sess.state.acp_session_id) {
                if !live.client.peer().is_closed() {
                    // Hot connection fast-path: inject any unconsumed mainline entries added
                    // outside this live turn (e.g. broadcast user prompts or landed branch
                    // replies — including branches that landed mid-turn while mainline was busy)
                    // into `pending_handoff_context` so a hot mainline agent is never blind
                    // to landed side branches (ADR 0007 P0-01).
                    if sess.pending_handoff_context.is_none() && !prior_mainline.is_empty() {
                        let tail_start = match sess.live_synced_up_to_entry_id.as_deref() {
                            Some(synced_id) => prior_mainline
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
                        let delta_entries: Vec<TranscriptEntry> = prior_mainline
                            .iter()
                            .enumerate()
                            .filter(|(idx, e)| {
                                *idx >= tail_start
                                    || unseen_set.contains(crate::reducer::entry_id_of(e))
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
            sess.state.header.status = SessionStatus::Connecting;
            let agent_id = sess.state.header.agent_id.clone();
            let current_epoch = sess.state.mainline_epoch;
            let aff = sess
                .provider_affinities
                .get(&agent_id)
                .filter(|a| !a.invalidated && a.mainline_epoch == current_epoch)
                .cloned();
            let policy = &self.inner.config.host_policy;
            let full_summary =
                build_handoff_summary(&prior_mainline, false, policy).or_else(|| {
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
                    Some(synced_id) => prior_mainline
                        .iter()
                        .position(|e| crate::reducer::entry_id_of(e) == synced_id)
                        .map(|pos| pos + 1)
                        .unwrap_or(0),
                    None => (record.synced_entry_count as usize).min(prior_mainline.len()),
                };
                let delta_entries: Vec<TranscriptEntry> = prior_mainline
                    .iter()
                    .enumerate()
                    .filter(|(idx, e)| {
                        *idx >= tail_start || unseen_set.contains(crate::reducer::entry_id_of(e))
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

        let connected = self
            .inner
            .transport_factory
            .connect(&manifest, &workspace_path, &effective_env)
            .await?;
        let client = AcpClient::new(connected.peer);

        // Spawn inbound event pump BEFORE initialize/load so notifications arrive in order.
        self.spawn_peer_event_pump(session_id.to_string(), connected.events);

        let client_meta = if manifest.capabilities.client_initialize_meta.is_null() {
            None
        } else {
            Some(manifest.capabilities.client_initialize_meta.clone())
        };
        let init_timeout = Duration::from_secs(manifest.launch.connect_timeout_secs)
            .max(self.inner.config.runtime.timeouts.min_connect_init);
        let init_result = tokio::time::timeout(
            init_timeout,
            client.initialize("polyglot-acpd", env!("CARGO_PKG_VERSION"), client_meta),
        )
        .await
        .map_err(|_| AcpdError::Timeout(format!("{} initialize timed out", manifest.name)))??;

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
            .collect();
        let effective_system_prompt = if init_result.has_session_capability("systemPrompt") {
            system_prompt
        } else {
            None
        };

        // 3-Tier Resume Ladder.
        let mut used_native_resume = false;
        let session_result = 'resume: {
            if let Some(aff) = &affinity {
                // Tier 1: session/resume
                if init_result.supports_resume_session() {
                    if let Ok(res) = client
                        .resume_session(
                            &aff.acp_session_id,
                            &workspace_path,
                            filtered_mcp_servers.clone(),
                        )
                        .await
                    {
                        used_native_resume = true;
                        break 'resume res;
                    }
                }
                // Tier 2: session/load with replay deduplication
                if init_result.supports_load_session() {
                    {
                        let mut map = self.inner.sessions.lock().await;
                        if let Some(sess) = map.get_mut(session_id) {
                            sess.replaying_load = true;
                        }
                    }
                    let load_res = client
                        .load_session(
                            &aff.acp_session_id,
                            &workspace_path,
                            filtered_mcp_servers.clone(),
                        )
                        .await;
                    {
                        let mut map = self.inner.sessions.lock().await;
                        if let Some(sess) = map.get_mut(session_id) {
                            sess.replaying_load = false;
                        }
                    }
                    if let Ok(res) = load_res {
                        used_native_resume = true;
                        break 'resume res;
                    }
                }
            }
            // Tier 3: fresh session/new + full handoff if prior entries exist
            client
                .new_session(
                    &workspace_path,
                    filtered_mcp_servers,
                    effective_system_prompt,
                )
                .await?
        };

        let acp_sid = session_result.session_id.clone();
        let observed_config_options = session_result.config_options.clone();
        let observed_tier = session_result.tier_name();
        let observed_native_steer = init_result.supports_native_steer();
        let manifest_bg_tools = manifest.extensions.background_tool_names.clone();
        let (pref_model, pref_thought, pref_mode) = {
            let mut map = self.inner.sessions.lock().await;
            let mut prefs = (None, None, None);
            if let Some(sess) = map.get_mut(session_id) {
                sess.semantic.set_background_tool_names(manifest_bg_tools);
                let mut ops = sess
                    .state
                    .apply_session_new(&session_result, &now_rfc3339());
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
                    child: connected.child,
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
            prefs
        };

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
                pref_model,
                pref_thought,
                pref_mode,
            )
            .await;
        }

        Ok((client, acp_sid))
    }

    pub(super) async fn apply_initial_session_preferences(
        &self,
        session_id: &str,
        client: &AcpClient,
        acp_sid: &str,
        pref_model: Option<String>,
        pref_thought: Option<String>,
        pref_mode: Option<String>,
    ) {
        let targets = [
            ("model", pref_model),
            ("thought", pref_thought),
            ("mode", pref_mode),
        ];
        for (slot, desired_opt) in targets {
            let Some(desired) = desired_opt else {
                continue;
            };
            if slot == "mode" && desired == self.inner.config.host_policy.bypass_permissions_mode_id
            {
                continue;
            }
            let resolved_id_and_current = {
                let map = self.inner.sessions.lock().await;
                map.get(session_id).and_then(|sess| {
                    sess.state
                        .config_options
                        .iter()
                        .find(|opt| match slot {
                            "model" => is_model_config_option(opt),
                            "thought" => is_thought_config_option(opt),
                            "mode" => is_mode_config_option(opt),
                            _ => false,
                        })
                        .map(|opt| (opt.id.clone(), opt.current_value.clone()))
                })
            };
            let (config_id, current_val) = match resolved_id_and_current {
                Some((id, cur)) => (id, cur),
                None if slot == "model" => ("model".to_string(), String::new()),
                None if slot == "mode" => ("mode".to_string(), String::new()),
                None => continue,
            };
            if !current_val.is_empty() && current_val == desired {
                continue;
            }
            match client
                .set_config_option(acp_sid, &config_id, &desired)
                .await
            {
                Ok(res) => {
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(session_id) {
                        let now = now_rfc3339();
                        let ops = sess.state.apply_update(
                            &crate::acp::ParsedSessionUpdate::ConfigOptionUpdate {
                                config_options: res.config_options,
                            },
                            &now,
                        );
                        self.push_ops_and_maybe_flush(sess, ops);
                    }
                }
                Err(err) if err.is_method_not_found() => {
                    let legacy = if slot == "model" {
                        client.set_model(acp_sid, &desired).await
                    } else if slot == "mode" {
                        client.set_mode(acp_sid, &desired).await
                    } else {
                        Err(err)
                    };
                    if let Err(lerr) = legacy {
                        debug!(session_id, slot, error = %lerr, "Initial preference legacy fallback failed");
                    }
                }
                Err(err) => {
                    debug!(session_id, slot, error = %err, "Initial preference apply failed");
                }
            }
        }
    }

    pub(super) fn spawn_peer_event_pump(
        &self,
        session_id: String,
        mut events: mpsc::Receiver<PeerEvent>,
    ) {
        let engine = self.clone();
        tokio::spawn(async move {
            while let Some(ev) = events.recv().await {
                match ev {
                    PeerEvent::Notification { method, params } => {
                        if crate::providers::is_session_update_notification(&method) {
                            let Some(val) = params else { continue };
                            let Ok(notif) =
                                serde_json::from_value::<SessionUpdateNotification>(val)
                            else {
                                continue;
                            };
                            let parsed = parse_session_update(&notif.update);
                            let mut boundary_cancel: Option<(AcpClient, String)> = None;
                            let mut schedule_bg_yield: Option<(u64, u64)> = None;
                            let mut schedule_compact_grace: Option<u64> = None;
                            {
                                let mut map = engine.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    // During Tier-2 `session/load`, suppress replayed chat entries that
                                    // are already hydrated while still accepting metadata/config.
                                    if sess.replaying_load
                                        && matches!(
                                            parsed,
                                            crate::acp::ParsedSessionUpdate::AgentMessageChunk { .. }
                                                | crate::acp::ParsedSessionUpdate::AgentThoughtChunk { .. }
                                                | crate::acp::ParsedSessionUpdate::ToolCall { .. }
                                                | crate::acp::ParsedSessionUpdate::ToolCallUpdate { .. }
                                        )
                                    {
                                        continue;
                                    }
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
                                            ..
                                        }
                                        | crate::acp::ParsedSessionUpdate::AgentMessageChunk {
                                            text,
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
                                        ops.extend(sess.state.apply_update(&parsed, &now));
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
                                                && !sess.compacting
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
                                            boundary_cancel = Some((live.client.clone(), acp_sid));
                                        }
                                    } else if reached_boundary {
                                        if let Some(pending) = sess.pending_compaction.as_mut() {
                                            if !pending.cancelling {
                                                if let (Some(live), Some(acp_sid)) = (
                                                    sess.live.as_ref(),
                                                    sess.state.acp_session_id.clone(),
                                                ) {
                                                    pending.cancelling = true;
                                                    boundary_cancel =
                                                        Some((live.client.clone(), acp_sid));
                                                }
                                            }
                                        }
                                    }
                                    let bg_wait_candidate = semantic_events.iter().any(|ev| {
                                        matches!(ev, SemanticEvent::BackgroundWaitCandidate { .. })
                                    });
                                    if bg_wait_candidate
                                        && matches!(
                                            sess.state.header.status,
                                            SessionStatus::Running | SessionStatus::Connecting
                                        )
                                        && sess.foreground_yield_tx.is_some()
                                    {
                                        schedule_bg_yield =
                                            Some((sess.active_turn_gen, sess.last_update_tick));
                                    }
                                    engine.push_ops_and_maybe_flush(sess, ops);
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
                                            && sess.semantic.active_background_count() > 0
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
                                        map.get_mut(&sid_compact).and_then(|sess| {
                                            if sess.active_turn_gen == expected_gen
                                                && sess.state.header.status
                                                    == SessionStatus::Running
                                                && !sess.compacting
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
                                                    if let Some(pending) =
                                                        sess.pending_compaction.as_mut()
                                                    {
                                                        pending.cancelling = true;
                                                    }
                                                    return Some((client, acp_sid));
                                                }
                                            }
                                            None
                                        })
                                    };
                                    if let Some((client, acp_sid)) = cancel_target {
                                        engine_compact
                                            .cancel_pending_approvals_for_session(&sid_compact)
                                            .await;
                                        let _ = client.cancel(&acp_sid).await;
                                    }
                                });
                            }
                            if let Some((client, acp_sid)) = boundary_cancel {
                                engine
                                    .cancel_pending_approvals_for_session(&session_id)
                                    .await;
                                let _ = client.cancel(&acp_sid).await;
                            }
                        }
                    }
                    PeerEvent::IncomingRequest(req) => {
                        let engine_req = engine.clone();
                        let sid_req = session_id.clone();
                        tokio::spawn(async move {
                            engine_req
                                .handle_agent_incoming_request(&sid_req, req)
                                .await;
                        });
                    }
                    PeerEvent::ProtocolError(msg) => {
                        warn!(session_id = %session_id, error = %msg, "ACP protocol error");
                    }
                    PeerEvent::Closed => {
                        engine
                            .cancel_pending_approvals_for_session(&session_id)
                            .await;
                        engine.cancel_pending_hooks_for_session(&session_id).await;
                        let mut map = engine.inner.sessions.lock().await;
                        if let Some(sess) = map.get_mut(&session_id) {
                            let was_live = sess.live.take().is_some();
                            let engine_owns_compaction = sess.active_compaction_gen.is_some();
                            let was_compacting = !engine_owns_compaction
                                && (sess.compacting || sess.state.usage.compaction_in_progress);
                            sess.telemetry.reset();
                            sess.pending_compaction = None;
                            sess.native_auto_compact_env_injected = false;
                            sess.mid_turn_auto_compact_streak = 0;
                            if !engine_owns_compaction {
                                sess.compacting = false;
                                sess.compaction_summary_buf.clear();
                                sess.compaction_tokens_before = None;
                                sess.state.usage.compaction_in_progress = false;
                            }
                            let had_live_tps = sess.state.usage.live_tps.take().is_some();
                            sess.live_synced_up_to_entry_id = None;
                            sess.foreground_yield_tx = None;
                            sess.detached_bg_wait_gen = None;
                            sess.state.header.is_connected = false;
                            let _ = sess.semantic.on_agent_disconnected();
                            let bg_dirty = sess.semantic.take_background_dirty();
                            let steer_was_active = sess.steer_phase != SteerPhase::Idle;
                            if steer_was_active {
                                sess.steer_phase = SteerPhase::Idle;
                            }
                            if was_live
                                && matches!(
                                    sess.state.header.status,
                                    SessionStatus::Running
                                        | SessionStatus::Connecting
                                        | SessionStatus::NeedsPermission
                                )
                            {
                                let now = now_rfc3339();
                                let mut ops = sess.state.finalize_all_open_entries(
                                    &now,
                                    crate::acp::ToolCallStatus::Failed,
                                );
                                sess.state.header.status = SessionStatus::Error;
                                sess.state.header.activity_state = AgentActivityState::Error;
                                sess.state.header.updated_at = Some(now);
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
                                engine.push_ops_and_maybe_flush(sess, ops);
                            } else if was_compacting || bg_dirty || steer_was_active {
                                let mut ops = Vec::new();
                                if was_compacting {
                                    let now = now_rfc3339();
                                    ops.extend(sess.state.finalize_all_open_entries(
                                        &now,
                                        crate::acp::ToolCallStatus::Failed,
                                    ));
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
                                engine.push_ops_and_maybe_flush(sess, ops);
                            }
                        }
                        break;
                    }
                    PeerEvent::WireLog(_) => {}
                }
            }
        });
    }
}
