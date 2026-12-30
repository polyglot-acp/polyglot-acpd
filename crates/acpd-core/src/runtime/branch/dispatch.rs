//! Parallel side-branch broadcast, manual fork, subprocess turn execution, and live branch event
//! pumping (`ADR 0007`, `ADR 0003 §2.2`).
//!
//! - **Upstream callers:** `crate::runtime::AcpdEngine::handle_envelope`, `crate::runtime::branch::followup`.
//! - **Downstream callees:** `crate::providers` ACP clients/quirks, `crate::state::branch_lifecycle`,
//!   `crate::config::{RuntimeConfig, HostPolicy}`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::mpsc;
use tracing::warn;
use uuid::Uuid;

use crate::acp::{
    parse_session_update, ConfigOption, ContentBlock, ParsedSessionUpdate, SessionNewResult,
    SessionUpdateNotification, ToolCallStatus,
};
use crate::client::AcpClient;
use crate::hub::{
    BranchDisposalReason, BranchHandleRecord, BranchHandleStatus, BranchLandedBy,
    BranchReturnPolicy, BranchTargetSpec, BranchTurnStatus, SessionBranchBroadcastRequest,
    SessionBranchBroadcastResult, SessionBranchForkRequest, SessionStatus, SideBranchStatus,
    TranscriptDeltaOp,
};
use crate::now_rfc3339;
use crate::state::{entry_branch_id, entry_id_of, entry_is_detached};
use crate::transport::PeerEvent;

use super::permission::{decide_side_branch_permission, prepare_side_branch_mcp_servers};
use super::SideBranchRunParams;
use crate::runtime::prompt::build_blocks_from_attachments;
use crate::runtime::session::build_handoff_summary;
use crate::runtime::{AcpdEngine, BranchRuntimeMeta, ForkTextSinks, LiveAgentHandle};

impl AcpdEngine {
    /// Fans out a single prompt in parallel across 1..=4 target models as isolated
    /// attached side branches (`session.branch.broadcast`, ADR 0007 M2/M3).
    pub(in crate::runtime) async fn handle_session_branch_broadcast(
        &self,
        corr_id: String,
        req: SessionBranchBroadcastRequest,
    ) {
        let branch_limits = &self.inner.config.runtime.branch_limits;
        let max_fanout_depth = branch_limits.max_fanout_depth;
        let max_fanout_targets = branch_limits.max_fanout_targets;
        if req.fanout_depth >= max_fanout_depth {
            self.emit_error(
                corr_id,
                "max_fanout_depth_exceeded",
                format!(
                    "fan-out depth {} exceeds maximum allowed depth {}",
                    req.fanout_depth + 1,
                    max_fanout_depth
                ),
            );
            return;
        }
        if req.targets.is_empty() || req.targets.len() > max_fanout_targets {
            self.emit_error(
                corr_id,
                "invalid_payload",
                format!(
                    "session.branch.broadcast requires between 1 and {max_fanout_targets} targets (got {})",
                    req.targets.len()
                ),
            );
            return;
        }
        if req.prompt.trim().is_empty() && req.blocks.is_empty() && req.attachments.is_empty() {
            self.emit_error(
                corr_id,
                "invalid_payload",
                "session.branch.broadcast requires a non-empty prompt, blocks, or attachments"
                    .to_string(),
            );
            return;
        }
        for target in &req.targets {
            if target.worktree_path.is_some() && !target.bypass_permissions {
                self.emit_error(
                    corr_id,
                    "bypass_permissions_required",
                    format!(
                        "worktree-bound side branch for \"{}\" requires bypassPermissions=true",
                        target.agent_profile_id
                    ),
                );
                return;
            }
        }
        // Validate every target provider manifest BEFORE mutating mainline state.
        for target in &req.targets {
            if self.find_manifest(&target.agent_profile_id).await.is_none() {
                self.emit_error(
                    corr_id,
                    "provider_not_found",
                    format!(
                        "provider manifest \"{}\" is not loaded",
                        target.agent_profile_id
                    ),
                );
                return;
            }
        }

        let return_policy = req.resolved_return_policy();
        let auto_land = req.auto_land || return_policy == BranchReturnPolicy::Direct;
        let attachment_summaries = req
            .attachments
            .iter()
            .cloned()
            .map(crate::hub::PromptAttachmentInput::into_summary)
            .collect::<Vec<_>>();
        let resolved_blocks: Vec<ContentBlock> = if !req.blocks.is_empty() {
            req.blocks.clone()
        } else if !req.attachments.is_empty() {
            build_blocks_from_attachments(
                &req.prompt,
                &req.attachments,
                self.inner.config.runtime.limits.max_inline_image_bytes,
                &self.inner.config.host_policy,
            )
        } else {
            vec![ContentBlock::Text {
                text: req.prompt.clone(),
            }]
        };

        let now = now_rfc3339();
        let (
            anchor_entry_id,
            mainline_epoch,
            workspace_path,
            handoff_summary,
            fork_candidate,
            created_branches,
            base_mcp_servers,
            base_system_prompt,
            base_env_overrides,
        ) = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };

            let mut ops = Vec::new();
            let explicit_anchor = req
                .anchor_entry_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let anchor_id = if let Some(explicit_anchor) = explicit_anchor {
                let exists = sess.state.entries.iter().any(|e| {
                    entry_id_of(e) == explicit_anchor
                        && !entry_is_detached(e)
                        && entry_branch_id(e).is_none()
                });
                if !exists {
                    self.emit_error(
                        corr_id,
                        "not_found",
                        format!("anchor entry \"{explicit_anchor}\" not found on mainline"),
                    );
                    return;
                }
                explicit_anchor.to_string()
            } else {
                let (created_id, prompt_ops) = sess.state.append_broadcast_anchor_prompt_rich(
                    req.prompt.clone(),
                    attachment_summaries,
                    &now,
                );
                if matches!(
                    sess.state.header.status,
                    SessionStatus::Running
                        | SessionStatus::Connecting
                        | SessionStatus::NeedsPermission
                ) {
                    sess.unseen_mainline_entry_ids.push(created_id.clone());
                }
                ops.extend(prompt_ops);
                created_id
            };

            // Build handoff context strictly from active mainline entries up to the anchor
            // (excluding the newly appended prompt itself so it does not echo twice).
            let anchor_pos = sess
                .state
                .entries
                .iter()
                .position(|e| entry_id_of(e) == anchor_id)
                .unwrap_or(sess.state.entries.len());
            let prior_entries = if explicit_anchor.is_some() {
                &sess.state.entries[..=anchor_pos.min(sess.state.entries.len().saturating_sub(1))]
            } else {
                &sess.state.entries[..anchor_pos]
            };
            let handoff_summary =
                build_handoff_summary(prior_entries, false, &self.inner.config.host_policy);

            // Identify if a same-provider native ACP `session/fork` candidate matches the exact
            // synced mainline prefix prior to this broadcast anchor.
            let fork_prefix_entry_id = prior_entries
                .iter()
                .rev()
                .find(|e| !entry_is_detached(e) && entry_branch_id(e).is_none())
                .map(|e| entry_id_of(e).to_string());
            let current_epoch = sess.state.mainline_epoch;
            let fork_candidate = fork_prefix_entry_id.and_then(|prefix_id| {
                sess.provider_affinities
                    .iter()
                    .find(|(_, aff)| {
                        !aff.invalidated
                            && aff.mainline_epoch == current_epoch
                            && aff.synced_up_to_entry_id.as_deref() == Some(prefix_id.as_str())
                    })
                    .map(|(aid, aff)| (aid.clone(), aff.acp_session_id.clone()))
            });

            let mut created_branches = Vec::with_capacity(req.targets.len());
            for target in &req.targets {
                let branch_id = format!(
                    "br_{}_{}",
                    target.agent_profile_id,
                    &Uuid::new_v4().simple().to_string()[..8]
                );
                let mut record = sess.state.create_side_branch_with_policy(
                    branch_id.clone(),
                    anchor_id.clone(),
                    target.agent_profile_id.clone(),
                    target.title.clone(),
                    target.worktree_path.clone(),
                    Some(return_policy),
                    &now,
                );
                if let Some(stored) = sess
                    .state
                    .side_branches
                    .iter_mut()
                    .find(|b| b.branch_id == branch_id)
                {
                    stored.turn_status = Some(BranchTurnStatus::Running);
                }
                record.turn_status = Some(BranchTurnStatus::Running);
                sess.active_branch_turns.insert(branch_id.clone());
                sess.cancelled_branches.remove(&branch_id);
                if !target.config_overrides.is_empty() {
                    let meta = sess.branch_runtime.entry(branch_id.clone()).or_default();
                    meta.config_overrides = target.config_overrides.clone();
                }
                created_branches.push(record);
            }

            ops.push(TranscriptDeltaOp::SideBranchesReplace {
                side_branches: sess.state.side_branches.clone(),
            });
            self.push_ops_and_maybe_flush(sess, ops);

            let mcp = if req.mcp_servers.is_empty() {
                sess.mcp_servers.clone()
            } else {
                req.mcp_servers.clone()
            };
            let sys_prompt = req
                .system_prompt
                .clone()
                .or_else(|| sess.system_prompt.clone());
            let mut env = sess.env_overrides.clone();
            env.extend(req.env_overrides.clone());

            (
                anchor_id,
                sess.state.mainline_epoch,
                sess.state.header.workspace_path.clone(),
                handoff_summary,
                fork_candidate,
                created_branches,
                mcp,
                sys_prompt,
                env,
            )
        };

        let result = SessionBranchBroadcastResult {
            session_id: req.session_id.clone(),
            anchor_entry_id,
            mainline_epoch,
            branches: created_branches.clone(),
        };
        self.emit_typed("session.branch.broadcast.result", Some(corr_id), &result);
        self.emit(self.build_incremental_inventory_envelope().await);

        // Pre-mint one shared `mergeGroupId` for multi-target `auto_land` broadcasts so all
        // parallel replies converge onto a single Lane 0 merge node on `main` (`#1`).
        let broadcast_merge_group_id = (auto_land && req.targets.len() >= 2)
            .then(|| format!("mg_{}", &Uuid::new_v4().simple().to_string()[..12]));

        // Spawn one isolated concurrent execution task per target branch.
        for (branch, target) in created_branches.into_iter().zip(req.targets) {
            let engine = self.clone();
            let session_id = req.session_id.clone();
            let prompt_blocks = resolved_blocks.clone();
            let cwd = target
                .worktree_path
                .clone()
                .unwrap_or_else(|| workspace_path.clone());
            let handoff = handoff_summary.clone();
            let fork_source_acp_sid = if target.worktree_path.is_none() {
                fork_candidate.as_ref().and_then(|(aid, acp_sid)| {
                    (aid == &target.agent_profile_id).then(|| acp_sid.clone())
                })
            } else {
                None
            };
            let mcp = base_mcp_servers.clone();
            let sys_prompt = base_system_prompt.clone();
            let env = base_env_overrides.clone();
            let direct_insert_max_chars = req.direct_insert_max_chars;
            let auto_land_merge_group_id = broadcast_merge_group_id.clone();

            tokio::spawn(async move {
                engine
                    .run_side_branch_turn(SideBranchRunParams {
                        session_id,
                        branch,
                        target,
                        cwd,
                        prompt_blocks,
                        handoff_summary: handoff,
                        fork_source_acp_sid,
                        resume_acp_sid: None,
                        mcp_servers: mcp,
                        system_prompt: sys_prompt,
                        env_overrides: env,
                        return_policy,
                        auto_land,
                        auto_land_merge_group_id,
                        direct_insert_max_chars,
                    })
                    .await;
            });
        }
    }

    /// Forks a single attached side branch from any mainline `anchor_entry_id` (`session.branch.fork`).
    pub(in crate::runtime) async fn handle_session_branch_fork(
        &self,
        corr_id: String,
        req: SessionBranchForkRequest,
    ) {
        if let Some(prompt) = req.prompt.filter(|p| !p.trim().is_empty()) {
            let broadcast_req = SessionBranchBroadcastRequest {
                node_id: None,
                session_id: req.session_id,
                prompt,
                anchor_entry_id: Some(req.anchor_entry_id),
                targets: vec![BranchTargetSpec {
                    agent_profile_id: req.agent_profile_id,
                    title: req.title,
                    worktree_path: req.worktree_path,
                    bypass_permissions: req.bypass_permissions,
                    config_overrides: req.config_overrides,
                }],
                auto_land: req.auto_land,
                return_policy: req.return_policy,
                max_rounds: None,
                blocks: Vec::new(),
                attachments: Vec::new(),
                fanout_depth: req.fanout_depth,
                direct_insert_max_chars: None,
                mcp_servers: req.mcp_servers,
                system_prompt: req.system_prompt,
                env_overrides: req.env_overrides,
            };
            self.handle_session_branch_broadcast(corr_id, broadcast_req)
                .await;
            return;
        }

        let max_fanout_depth = self.inner.config.runtime.branch_limits.max_fanout_depth;
        if req.fanout_depth >= max_fanout_depth {
            self.emit_error(
                corr_id,
                "max_fanout_depth_exceeded",
                format!(
                    "fan-out depth {} exceeds maximum allowed depth {}",
                    req.fanout_depth + 1,
                    max_fanout_depth
                ),
            );
            return;
        }
        if req.worktree_path.is_some() && !req.bypass_permissions {
            self.emit_error(
                corr_id,
                "bypass_permissions_required",
                format!(
                    "worktree-bound side branch for \"{}\" requires bypassPermissions=true",
                    req.agent_profile_id
                ),
            );
            return;
        }

        let return_policy = req.return_policy.unwrap_or(if req.auto_land {
            BranchReturnPolicy::Direct
        } else {
            BranchReturnPolicy::Manual
        });
        let now = now_rfc3339();
        let result = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let exists = sess.state.entries.iter().any(|e| {
                entry_id_of(e) == req.anchor_entry_id
                    && !entry_is_detached(e)
                    && entry_branch_id(e).is_none()
            });
            if !exists {
                self.emit_error(
                    corr_id,
                    "not_found",
                    format!(
                        "anchor entry \"{}\" not found on mainline",
                        req.anchor_entry_id
                    ),
                );
                return;
            }
            let branch_id = format!(
                "br_{}_{}",
                req.agent_profile_id,
                &Uuid::new_v4().simple().to_string()[..8]
            );
            let branch = sess.state.create_side_branch_with_policy(
                branch_id,
                req.anchor_entry_id.clone(),
                req.agent_profile_id,
                req.title,
                req.worktree_path,
                Some(return_policy),
                &now,
            );
            let ops = vec![TranscriptDeltaOp::SideBranchesReplace {
                side_branches: sess.state.side_branches.clone(),
            }];
            self.push_ops_and_maybe_flush(sess, ops);

            SessionBranchBroadcastResult {
                session_id: req.session_id,
                anchor_entry_id: req.anchor_entry_id,
                mainline_epoch: sess.state.mainline_epoch,
                branches: vec![branch],
            }
        };

        self.emit_typed("session.branch.broadcast.result", Some(corr_id), &result);
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    // Legacy complexity (85/25); split during follow-up refactor.
    #[allow(clippy::cognitive_complexity)]
    pub(super) async fn run_side_branch_turn(&self, params: SideBranchRunParams) {
        let SideBranchRunParams {
            session_id,
            branch,
            target,
            cwd,
            mut prompt_blocks,
            handoff_summary,
            fork_source_acp_sid,
            resume_acp_sid,
            mcp_servers,
            system_prompt,
            env_overrides,
            return_policy,
            auto_land,
            auto_land_merge_group_id,
            direct_insert_max_chars,
        } = params;

        let branch_id = branch.branch_id.clone();
        let agent_id = target.agent_profile_id.clone();
        let read_only = !target.bypass_permissions;
        let isolated_worktree = target.worktree_path.is_some();

        let Some(manifest) = self.find_manifest(&agent_id).await else {
            self.finish_failed_branch_launch(
                &session_id,
                &branch_id,
                &agent_id,
                format!("Provider manifest \"{agent_id}\" is not loaded."),
            )
            .await;
            return;
        };

        let mut connected = match self
            .inner
            .transport_factory
            .connect(&manifest, &cwd, &env_overrides)
            .await
        {
            Ok(conn) => conn,
            Err(err) => {
                self.finish_failed_branch_launch(
                    &session_id,
                    &branch_id,
                    &agent_id,
                    format!("Failed to launch provider \"{agent_id}\": {err}"),
                )
                .await;
                return;
            }
        };

        let client = AcpClient::new(connected.peer);
        let fork_sinks: ForkTextSinks = Arc::new(std::sync::Mutex::new(HashMap::new()));
        self.spawn_branch_event_pump(
            session_id.clone(),
            branch_id.clone(),
            agent_id.clone(),
            manifest.clone(),
            read_only,
            Arc::clone(&fork_sinks),
            connected.events,
        );

        let client_meta = if manifest.capabilities.client_initialize_meta.is_null() {
            None
        } else {
            Some(manifest.capabilities.client_initialize_meta.clone())
        };
        let init_timeout = Duration::from_secs(manifest.launch.connect_timeout_secs)
            .max(self.inner.config.runtime.timeouts.min_connect_init);
        let init_result = match tokio::time::timeout(
            init_timeout,
            client.initialize("polyglot-acpd", env!("CARGO_PKG_VERSION"), client_meta),
        )
        .await
        {
            Ok(Ok(res)) => res,
            Ok(Err(err)) => {
                client.close().await;
                if let Some(mut child) = connected.child.take() {
                    child.kill_tree().await;
                }
                self.finish_failed_branch_launch(
                    &session_id,
                    &branch_id,
                    &agent_id,
                    format!("ACP initialize failed: {err}"),
                )
                .await;
                return;
            }
            Err(_) => {
                client.close().await;
                if let Some(mut child) = connected.child.take() {
                    child.kill_tree().await;
                }
                self.finish_failed_branch_launch(
                    &session_id,
                    &branch_id,
                    &agent_id,
                    format!("{} initialize timed out", manifest.name),
                )
                .await;
                return;
            }
        };

        // Filter & rewrite MCP servers specifically for this side branch (P0-02, P0-07):
        // - Strip `polyglot_plan` always (never hijack global mainline plan)
        // - Strip `polyglot_browser` & `polyglot_computer_use` in read-only branches
        // - Rewrite `polyglot_app` URL to append `/branches/<branchId>`
        // - Filter HTTP/SSE servers by target provider's actual capabilities
        let allow_http_mcp =
            crate::providers::supports_http_mcp_for_provider(&init_result, &manifest);
        let policy = &self.inner.config.host_policy;
        let filtered_mcp_servers = prepare_side_branch_mcp_servers(
            mcp_servers,
            &branch_id,
            read_only,
            allow_http_mcp,
            policy,
        );

        let directive_policy = if auto_land {
            BranchReturnPolicy::Direct
        } else {
            return_policy
        };
        let branch_directive = policy.build_branch_context_directive_with_workspace(
            &session_id,
            &branch_id,
            directive_policy,
            read_only,
            isolated_worktree,
        );
        let supports_system_prompt = init_result.has_session_capability("systemPrompt");
        let effective_system_prompt = if supports_system_prompt {
            Some(merge_branch_system_prompt(system_prompt, &branch_directive))
        } else {
            None
        };

        // Side-branch session acquisition ladder (`ADR 0003 §2.2`, `ADR 0007`):
        // 1. Cold follow-up: attempt native ACP `session/resume` using the branch's recorded
        //    upstream `acp_session_id` (supported by 4/4 integrated providers).
        // 2. Fresh same-provider broadcast: attempt native ACP `session/fork` when exact synced
        //    mainline prefix matches.
        // 3. Fallback: `session/new` + `handoff_summary` replay.
        let mut used_native_resume = false;
        let mut used_native_fork = false;
        let session_res = 'open: {
            if init_result.supports_resume_session() {
                if let Some(prev_sid) = resume_acp_sid.as_deref() {
                    if let Ok(Ok(resumed)) = tokio::time::timeout(
                        init_timeout,
                        client.resume_session(prev_sid, &cwd, filtered_mcp_servers.clone()),
                    )
                    .await
                    {
                        used_native_resume = true;
                        break 'open Ok(resumed);
                    }
                }
            }
            if init_result.supports_fork_session() {
                if let Some(source_sid) = fork_source_acp_sid.as_deref() {
                    if let Ok(Ok(forked)) = tokio::time::timeout(
                        init_timeout,
                        client.fork_session(source_sid, &cwd, filtered_mcp_servers.clone()),
                    )
                    .await
                    {
                        used_native_fork = true;
                        break 'open Ok(forked);
                    }
                }
            }
            match tokio::time::timeout(
                init_timeout,
                client.new_session(&cwd, filtered_mcp_servers, effective_system_prompt),
            )
            .await
            {
                Ok(res) => res,
                Err(_) => Err(crate::error::AcpdError::Timeout(format!(
                    "{} session/new timed out",
                    manifest.name
                ))),
            }
        };

        let new_res = match session_res {
            Ok(res) => res,
            Err(err) => {
                client.close().await;
                if let Some(mut child) = connected.child.take() {
                    child.kill_tree().await;
                }
                self.finish_failed_branch_launch(
                    &session_id,
                    &branch_id,
                    &agent_id,
                    format!("session/new failed: {err}"),
                )
                .await;
                return;
            }
        };

        let acp_sid = new_res.session_id.clone();
        let mut branch_config_options = new_res.config_options.clone();
        let (mut resolved_model_id, mut resolved_model_label) =
            extract_model_from_session_new(&new_res);

        // Apply per-target `configOverrides` (e.g. `model`, `thought_level`) cleanly before prompting,
        // capturing returned configOptions to resolve exact model telemetry (`#13`).
        for (config_id, value) in &target.config_overrides {
            match client.set_config_option(&acp_sid, config_id, value).await {
                Ok(res) if !res.config_options.is_empty() => {
                    branch_config_options = res.config_options;
                    let (mid, mlabel) = extract_model_from_config_options(&branch_config_options);
                    if mid.is_some() {
                        resolved_model_id = mid;
                    }
                    if mlabel.is_some() {
                        resolved_model_label = mlabel;
                    }
                }
                Err(err) if err.is_method_not_found() && config_id == "model" => {
                    let _ = client.set_model(&acp_sid, value).await;
                }
                Err(err) if err.is_method_not_found() && config_id == "mode" => {
                    let _ = client.set_mode(&acp_sid, value).await;
                }
                _ => {}
            }
        }

        // Resolve human-readable model label from explicit configOverrides["model"], branch
        // configOptions, or cached AgentDescriptor (`#13`).
        let cached_agent_options = {
            let agents = self.inner.agents.lock().await;
            agents
                .iter()
                .find(|a| a.id == agent_id)
                .map(|a| a.config_options.clone())
                .unwrap_or_default()
        };
        if let Some(override_model) = target
            .config_overrides
            .get("model")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            if resolved_model_id.as_deref() != Some(override_model) {
                resolved_model_id = Some(override_model.to_string());
                resolved_model_label =
                    lookup_model_label_in_options(&branch_config_options, override_model)
                        .or_else(|| {
                            lookup_model_label_in_options(&cached_agent_options, override_model)
                        })
                        .or_else(|| Some(override_model.to_string()));
            } else if resolved_model_label.is_none() {
                resolved_model_label =
                    lookup_model_label_in_options(&branch_config_options, override_model)
                        .or_else(|| {
                            lookup_model_label_in_options(&cached_agent_options, override_model)
                        })
                        .or_else(|| Some(override_model.to_string()));
            }
        } else if resolved_model_id.is_none() && resolved_model_label.is_none() {
            let (cached_mid, cached_label) =
                extract_model_from_config_options(&cached_agent_options);
            resolved_model_id = cached_mid;
            resolved_model_label = cached_label;
        }

        // Register the isolated live branch handle + BranchHandleRecord; abort cleanly if the
        // session was deleted or branch was already detached/cancelled during connect (P1-07).
        let should_proceed = {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(&session_id) {
                let branch_still_active = sess
                    .state
                    .side_branches
                    .iter()
                    .find(|b| b.branch_id == branch_id)
                    .is_some_and(|b| b.status != SideBranchStatus::Detached);
                let cancelled = sess.cancelled_branches.contains(&branch_id);
                if branch_still_active && !cancelled {
                    sess.live_branches.insert(
                        branch_id.clone(),
                        LiveAgentHandle {
                            client: client.clone(),
                            init_result,
                            child: connected.child.take(),
                            fork_sinks: Arc::clone(&fork_sinks),
                        },
                    );
                    sess.branch_runtime.insert(
                        branch_id.clone(),
                        BranchRuntimeMeta {
                            config_overrides: target.config_overrides.clone(),
                            model_id: resolved_model_id.clone(),
                            model_label: resolved_model_label.clone(),
                            last_turn_usage: None,
                        },
                    );
                    if !used_native_resume {
                        // Invalidate any prior stale active handle for this branch before registering
                        // the newly minted `session/new` or `session/fork` handle.
                        for h in &mut sess.state.branch_handles {
                            if h.branch_id == branch_id && h.status == BranchHandleStatus::Active {
                                h.status = BranchHandleStatus::Invalidated;
                            }
                        }
                    }
                    let already_tracked = sess.state.branch_handles.iter().any(|h| {
                        h.branch_id == branch_id
                            && h.acp_session_id == acp_sid
                            && h.status == BranchHandleStatus::Active
                    });
                    if !already_tracked {
                        sess.state.branch_handles.push(BranchHandleRecord {
                            branch_id: branch_id.clone(),
                            agent_profile_id: agent_id.clone(),
                            mainline_epoch: branch.mainline_epoch,
                            acp_session_id: acp_sid.clone(),
                            synced_entry_count: 0,
                            synced_up_to_entry_id: Some(branch.anchor_entry_id.clone()),
                            status: BranchHandleStatus::Active,
                        });
                    }
                    let ops = vec![TranscriptDeltaOp::BranchHandlesReplace {
                        branch_handles: sess.state.branch_handles.clone(),
                    }];
                    self.push_ops_and_maybe_flush(sess, ops);
                    true
                } else {
                    sess.active_branch_turns.remove(&branch_id);
                    sess.cancelled_branches.remove(&branch_id);
                    false
                }
            } else {
                false
            }
        };

        if !should_proceed {
            client.close().await;
            if let Some(mut child) = connected.child.take() {
                child.kill_tree().await;
            }
            return;
        }

        // Compose prompt prefix:
        // - When `used_native_resume` succeeded, the upstream session already carries both the
        //   branch context directive and full prior branch transcript, so skip duplicate prefixes.
        // - Include `<polyglot_branch_context>` inline when `systemPrompt` capability is absent
        //   or when native `session/fork` was used (since `session/fork` takes no `systemPrompt`).
        // - Include `handoff_summary` only when neither native resume nor native fork succeeded.
        let mut prefix_parts: Vec<String> = Vec::new();
        if !used_native_resume && (!supports_system_prompt || used_native_fork) {
            prefix_parts.push(branch_directive);
        }
        if !used_native_resume && !used_native_fork {
            if let Some(ctx) = handoff_summary.filter(|s| !s.trim().is_empty()) {
                prefix_parts.push(ctx);
            }
        }
        if !prefix_parts.is_empty() {
            let prefix = prefix_parts.join("\n\n");
            if let Some(ContentBlock::Text { text }) = prompt_blocks
                .iter_mut()
                .find(|b| matches!(b, ContentBlock::Text { .. }))
            {
                if text.trim().is_empty() {
                    *text = prefix;
                } else {
                    *text = format!("{prefix}\n\n{text}");
                }
            } else {
                prompt_blocks.insert(0, ContentBlock::Text { text: prefix });
            }
        }

        let turn_start = Instant::now();
        let prompt_res = client.prompt(&acp_sid, prompt_blocks).await;
        let duration_ms = turn_start.elapsed().as_millis() as u64;
        let prompt_usage = prompt_res.as_ref().ok().and_then(|r| r.usage.clone());
        let prompt_err = prompt_res.err();
        // Give the branch event pump a chance to flush any buffered session/update frames.
        tokio::task::yield_now().await;

        // Settle open streaming entries, stamp telemetry parity, update turn_status, and check cancelled / pending disposal.
        let now = now_rfc3339();
        let (should_append_err, should_auto_land, pending_disposal) = {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(&session_id) {
                sess.active_branch_turns.remove(&branch_id);
                let was_cancelled = sess.cancelled_branches.remove(&branch_id);
                let branch_status = sess
                    .state
                    .side_branches
                    .iter()
                    .find(|b| b.branch_id == branch_id)
                    .map(|b| b.status);
                let is_still_active = branch_status == Some(SideBranchStatus::Active);
                let should_err = prompt_err.is_some() && !was_cancelled && is_still_active;
                let tool_status = if should_err || was_cancelled {
                    ToolCallStatus::Failed
                } else {
                    ToolCallStatus::Completed
                };
                let mut ops =
                    sess.state
                        .finalize_branch_open_entries(&branch_id, &now, tool_status);
                let (buffered_usage, latest_model_id, latest_model_label) = sess
                    .branch_runtime
                    .get_mut(&branch_id)
                    .map(|m| {
                        (
                            m.last_turn_usage.take(),
                            m.model_id.clone(),
                            m.model_label.clone(),
                        )
                    })
                    .unwrap_or((
                        None,
                        resolved_model_id.clone(),
                        resolved_model_label.clone(),
                    ));
                let final_usage = prompt_usage.or(buffered_usage);
                ops.extend(sess.state.stamp_branch_turn_telemetry(
                    &branch_id,
                    final_usage,
                    Some(duration_ms),
                    latest_model_id,
                    latest_model_label,
                    &now,
                ));
                let has_assistant_reply = sess.state.has_branch_assistant_reply(&branch_id);
                let has_failed_tool_only =
                    !has_assistant_reply && sess.state.has_branch_failed_tool_call(&branch_id);
                let (next_turn_status, can_auto_land) = resolve_branch_turn_completion(
                    should_err,
                    prompt_err.is_some(),
                    was_cancelled,
                    is_still_active,
                    auto_land,
                    sess.pending_branch_disposals.contains_key(&branch_id),
                    has_assistant_reply,
                    has_failed_tool_only,
                );
                ops.extend(
                    sess.state
                        .set_branch_turn_status(&branch_id, next_turn_status, &now),
                );
                if !ops.is_empty() {
                    self.push_ops_and_maybe_flush(sess, ops);
                }
                let pending = sess.pending_branch_disposals.remove(&branch_id);
                (should_err, can_auto_land, pending)
            } else {
                (false, false, None)
            }
        };

        if should_append_err {
            if let Some(err) = prompt_err {
                warn!("side branch {branch_id} ({agent_id}) prompt failed: {err}");
                self.append_branch_error_note(
                    &session_id,
                    &branch_id,
                    &agent_id,
                    format!("Branch turn error: {err}"),
                )
                .await;
            }
        }

        if should_auto_land {
            let now_land = now_rfc3339();
            let landed_agent = {
                let mut map = self.inner.sessions.lock().await;
                if let Some(sess) = map.get_mut(&session_id) {
                    if let Ok(outcome) = sess.state.try_land_side_branch(
                        &branch_id,
                        None,
                        direct_insert_max_chars,
                        false,
                        None,
                        Some(BranchLandedBy::Auto),
                        auto_land_merge_group_id,
                        &now_land,
                    ) {
                        if matches!(
                            sess.state.header.status,
                            SessionStatus::Running
                                | SessionStatus::Connecting
                                | SessionStatus::NeedsPermission
                        ) {
                            sess.unseen_mainline_entry_ids
                                .push(outcome.summary_entry_id.clone());
                        }
                        self.push_ops_and_maybe_flush(sess, outcome.ops);
                        Some(outcome.agent_profile_id)
                    } else {
                        None
                    }
                } else {
                    None
                }
            };
            if let Some(aid) = landed_agent {
                let _ = self
                    .dispose_branch_internal(
                        &session_id,
                        &branch_id,
                        Some(aid),
                        BranchDisposalReason::Landed,
                        None,
                    )
                    .await;
                self.emit(self.build_incremental_inventory_envelope().await);
            }
        } else if let Some(reason) = pending_disposal {
            let _ = self
                .dispose_branch_internal(&session_id, &branch_id, Some(agent_id), reason, None)
                .await;
            self.emit(self.build_incremental_inventory_envelope().await);
        }
    }

    async fn finish_failed_branch_launch(
        &self,
        session_id: &str,
        branch_id: &str,
        agent_id: &str,
        message: String,
    ) {
        let now = now_rfc3339();
        let should_append = {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(session_id) {
                sess.active_branch_turns.remove(branch_id);
                let was_cancelled = sess.cancelled_branches.remove(branch_id);
                sess.pending_branch_disposals.remove(branch_id);
                let is_still_active = sess
                    .state
                    .side_branches
                    .iter()
                    .find(|b| b.branch_id == branch_id)
                    .is_some_and(|b| b.status == SideBranchStatus::Active);
                let status = if was_cancelled {
                    BranchTurnStatus::Idle
                } else {
                    BranchTurnStatus::Error
                };
                let ops = sess.state.set_branch_turn_status(branch_id, status, &now);
                self.push_ops_and_maybe_flush(sess, ops);
                !was_cancelled && is_still_active
            } else {
                false
            }
        };
        if should_append {
            self.append_branch_error_note(session_id, branch_id, agent_id, message)
                .await;
        }
    }

    pub(super) async fn append_branch_error_note(
        &self,
        session_id: &str,
        branch_id: &str,
        agent_id: &str,
        message: String,
    ) {
        let now = now_rfc3339();
        let mut map = self.inner.sessions.lock().await;
        if let Some(sess) = map.get_mut(session_id) {
            let mut ops = sess
                .state
                .apply_branch_message_chunk(branch_id, agent_id, &message, &now);
            ops.extend(sess.state.finalize_branch_open_entries(
                branch_id,
                &now,
                ToolCallStatus::Failed,
            ));
            self.push_ops_and_maybe_flush(sess, ops);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_branch_event_pump(
        &self,
        session_id: String,
        branch_id: String,
        agent_id: String,
        manifest: crate::provider::ProviderManifest,
        read_only: bool,
        fork_sinks: ForkTextSinks,
        mut events: mpsc::Receiver<PeerEvent>,
    ) {
        let engine = self.clone();
        tokio::spawn(async move {
            while let Some(event) = events.recv().await {
                match event {
                    PeerEvent::Notification { method, params } => {
                        if !manifest.is_session_update_notification(&method) {
                            continue;
                        }
                        let Some(val) = params else { continue };
                        let Ok(notif) = serde_json::from_value::<SessionUpdateNotification>(val)
                        else {
                            continue;
                        };
                        let parsed = parse_session_update(&notif.update);

                        // Isolate temporary `session/fork` summarization traffic so the parent
                        // side branch transcript is never polluted (`#12`).
                        let fork_sink = fork_sinks
                            .lock()
                            .ok()
                            .and_then(|sinks| sinks.get(&notif.session_id).cloned());
                        if let Some(sink) = fork_sink {
                            if let ParsedSessionUpdate::AgentMessageChunk { text, .. } = parsed {
                                let _ = sink.send(text);
                            }
                            continue;
                        }

                        let now = now_rfc3339();
                        match parsed {
                            ParsedSessionUpdate::AgentMessageChunk { text, .. } => {
                                let mut map = engine.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    let (model_id, model_label) = sess
                                        .branch_runtime
                                        .get(&branch_id)
                                        .map(|m| (m.model_id.clone(), m.model_label.clone()))
                                        .unwrap_or((None, None));
                                    let ops = sess.state.apply_branch_message_chunk_with_model(
                                        &branch_id,
                                        &agent_id,
                                        model_id,
                                        model_label,
                                        &text,
                                        &now,
                                    );
                                    if !ops.is_empty() {
                                        engine.push_ops_and_maybe_flush(sess, ops);
                                    }
                                }
                            }
                            ParsedSessionUpdate::AgentThoughtChunk { text, .. } => {
                                let mut map = engine.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    let (model_id, model_label) = sess
                                        .branch_runtime
                                        .get(&branch_id)
                                        .map(|m| (m.model_id.clone(), m.model_label.clone()))
                                        .unwrap_or((None, None));
                                    let ops = sess.state.apply_branch_thought_chunk_with_model(
                                        &branch_id,
                                        &agent_id,
                                        model_id,
                                        model_label,
                                        &text,
                                        &now,
                                    );
                                    if !ops.is_empty() {
                                        engine.push_ops_and_maybe_flush(sess, ops);
                                    }
                                }
                            }
                            ParsedSessionUpdate::ToolCall {
                                tool_call_id,
                                title,
                                kind,
                                status,
                                locations,
                                content,
                                raw_input,
                                raw_output,
                                ..
                            } => {
                                let mut map = engine.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    let ops = sess.state.apply_branch_tool_call(
                                        &branch_id,
                                        &agent_id,
                                        &tool_call_id,
                                        &title,
                                        &kind,
                                        status,
                                        &locations,
                                        &content,
                                        &raw_input,
                                        &raw_output,
                                        &now,
                                    );
                                    if !ops.is_empty() {
                                        engine.push_ops_and_maybe_flush(sess, ops);
                                    }
                                }
                            }
                            ParsedSessionUpdate::ToolCallUpdate {
                                tool_call_id,
                                title,
                                kind,
                                status,
                                locations,
                                content,
                                raw_input,
                                raw_output,
                                terminal_meta_id,
                                terminal_output_delta,
                                terminal_exit_code,
                                ..
                            } => {
                                let mut map = engine.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    let ops = sess.state.apply_branch_tool_call_update(
                                        &branch_id,
                                        &agent_id,
                                        &tool_call_id,
                                        &title,
                                        &kind,
                                        status,
                                        &locations,
                                        &content,
                                        &raw_input,
                                        &raw_output,
                                        &terminal_meta_id,
                                        &terminal_output_delta,
                                        terminal_exit_code,
                                        &now,
                                    );
                                    if !ops.is_empty() {
                                        engine.push_ops_and_maybe_flush(sess, ops);
                                    }
                                }
                            }
                            ParsedSessionUpdate::ConfigOptionUpdate { config_options } => {
                                let (mid, mlabel) =
                                    extract_model_from_config_options(&config_options);
                                if mid.is_some() || mlabel.is_some() {
                                    let mut map = engine.inner.sessions.lock().await;
                                    if let Some(sess) = map.get_mut(&session_id) {
                                        let meta = sess
                                            .branch_runtime
                                            .entry(branch_id.clone())
                                            .or_default();
                                        if mid.is_some() {
                                            meta.model_id = mid;
                                        }
                                        if mlabel.is_some() {
                                            meta.model_label = mlabel;
                                        }
                                    }
                                }
                            }
                            ParsedSessionUpdate::SessionInfoUpdate { .. } => {
                                let (mid, mlabel) =
                                    extract_model_from_session_info_update(&notif.update);
                                if mid.is_some() || mlabel.is_some() {
                                    let mut map = engine.inner.sessions.lock().await;
                                    if let Some(sess) = map.get_mut(&session_id) {
                                        let meta = sess
                                            .branch_runtime
                                            .entry(branch_id.clone())
                                            .or_default();
                                        if mid.is_some() {
                                            meta.model_id = mid;
                                        }
                                        if mlabel.is_some() {
                                            meta.model_label = mlabel;
                                        }
                                    }
                                }
                            }
                            ParsedSessionUpdate::UsageUpdate {
                                turn_usage: Some(u),
                                ..
                            } => {
                                let mut map = engine.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    sess.branch_runtime
                                        .entry(branch_id.clone())
                                        .or_default()
                                        .last_turn_usage = Some(u.clone());
                                    let ops = sess.state.apply_branch_turn_usage(
                                        &branch_id,
                                        Some(u),
                                        None,
                                        &now,
                                    );
                                    if !ops.is_empty() {
                                        engine.push_ops_and_maybe_flush(sess, ops);
                                    }
                                }
                            }
                            ParsedSessionUpdate::TurnCompleted {
                                elapsed_ms, usage, ..
                            } => {
                                if usage.is_some() || elapsed_ms.is_some() {
                                    let mut map = engine.inner.sessions.lock().await;
                                    if let Some(sess) = map.get_mut(&session_id) {
                                        if let Some(u) = usage.clone() {
                                            sess.branch_runtime
                                                .entry(branch_id.clone())
                                                .or_default()
                                                .last_turn_usage = Some(u);
                                        }
                                        let ops = sess.state.apply_branch_turn_usage(
                                            &branch_id, usage, elapsed_ms, &now,
                                        );
                                        if !ops.is_empty() {
                                            engine.push_ops_and_maybe_flush(sess, ops);
                                        }
                                    }
                                }
                            }
                            // Side branches never overwrite canonical mainline Plan state (ADR 0007).
                            ParsedSessionUpdate::Plan { .. } => {}
                            _ => {}
                        }
                    }
                    PeerEvent::IncomingRequest(incoming) => {
                        let is_fork_session_req = incoming
                            .params
                            .as_ref()
                            .and_then(|p| p.get("sessionId").and_then(Value::as_str))
                            .is_some_and(|sid| {
                                fork_sinks
                                    .lock()
                                    .ok()
                                    .is_some_and(|sinks| sinks.contains_key(sid))
                            });
                        if is_fork_session_req {
                            let reply = if incoming.method == "session/request_permission" {
                                json!({ "outcome": { "outcome": "cancelled" } })
                            } else {
                                json!({ "action": "cancel" })
                            };
                            let _ = incoming.responder.reply_result(reply).await;
                        } else if incoming.method == "session/request_permission" {
                            let decision = decide_side_branch_permission(
                                incoming.params,
                                read_only,
                                &engine.inner.config.host_policy,
                            );
                            let _ = incoming.responder.reply_result(decision).await;
                        } else {
                            // Never let parallel side branches hijack mainline interactive questions;
                            // increment the branch's silent suppressed-questions counter (ADR 0007 §2.3).
                            if crate::providers::is_interactive_question_rpc(&incoming.method) {
                                let now = now_rfc3339();
                                let mut map = engine.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    let ops = sess
                                        .state
                                        .increment_branch_suppressed_questions(&branch_id, &now);
                                    if !ops.is_empty() {
                                        engine.push_ops_and_maybe_flush(sess, ops);
                                    }
                                }
                            }
                            let _ = incoming
                                .responder
                                .reply_result(json!({ "action": "cancel" }))
                                .await;
                        }
                    }
                    PeerEvent::Closed => break,
                    PeerEvent::WireLog(_) | PeerEvent::ProtocolError(_) => {}
                }
            }
        });
    }
}

fn extract_model_from_config_options(options: &[ConfigOption]) -> (Option<String>, Option<String>) {
    for opt in options {
        let cat = opt.category.as_deref().unwrap_or("");
        if cat == "model" || opt.id == "model" {
            let cur = opt.current_value.trim();
            if cur.is_empty() {
                continue;
            }
            let label = opt
                .options
                .iter()
                .find(|c| c.value == cur)
                .map(|c| c.name.trim().to_string())
                .filter(|s| !s.is_empty())
                .or_else(|| Some(cur.to_string()));
            return (Some(cur.to_string()), label);
        }
    }
    (None, None)
}

fn lookup_model_label_in_options(options: &[ConfigOption], model_id: &str) -> Option<String> {
    for opt in options {
        let cat = opt.category.as_deref().unwrap_or("");
        if cat == "model" || opt.id == "model" {
            if let Some(choice) = opt.options.iter().find(|c| c.value == model_id) {
                let name = choice.name.trim();
                if !name.is_empty() {
                    return Some(name.to_string());
                }
            }
        }
    }
    None
}

fn extract_model_from_session_new(res: &SessionNewResult) -> (Option<String>, Option<String>) {
    let (mid, mlabel) = extract_model_from_config_options(&res.config_options);
    if mid.is_some() || mlabel.is_some() {
        return (mid, mlabel);
    }
    if let Some(models) = &res.models {
        if let Some(model_id) = models
            .get("currentModelId")
            .or_else(|| models.get("current_model_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let label = models
                .get("availableModels")
                .or_else(|| models.get("available_models"))
                .and_then(Value::as_array)
                .and_then(|arr| {
                    arr.iter().find_map(|item| {
                        let id = item
                            .get("modelId")
                            .or_else(|| item.get("model_id"))
                            .or_else(|| item.get("id"))
                            .and_then(Value::as_str)?;
                        if id == model_id {
                            item.get("name")
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_string)
                        } else {
                            None
                        }
                    })
                })
                .unwrap_or_else(|| model_id.to_string());
            return (Some(model_id.to_string()), Some(label));
        }
    }
    (None, None)
}

fn extract_model_from_session_info_update(raw_update: &Value) -> (Option<String>, Option<String>) {
    let meta = raw_update.get("_meta");
    let pick = |keys: &[&str]| -> Option<String> {
        for key in keys {
            if let Some(s) = raw_update
                .get(*key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(s.to_string());
            }
            if let Some(s) = meta
                .and_then(|m| m.get(*key))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(s.to_string());
            }
        }
        None
    };
    let model_id = pick(&["modelId", "model_id", "model"]);
    let model_label = pick(&["modelLabel", "model_label", "modelName", "model_name"])
        .or_else(|| model_id.clone());
    (model_id, model_label)
}

fn merge_branch_system_prompt(existing: Option<Value>, directive: &str) -> Value {
    match existing {
        None | Some(Value::Null) => Value::String(directive.to_string()),
        Some(Value::String(s)) => {
            if s.trim().is_empty() {
                Value::String(directive.to_string())
            } else {
                Value::String(format!("{s}\n\n{directive}"))
            }
        }
        Some(Value::Object(mut obj)) => {
            if let Some(append) = obj.get("append").and_then(Value::as_str) {
                let merged = if append.trim().is_empty() {
                    directive.to_string()
                } else {
                    format!("{append}\n\n{directive}")
                };
                obj.insert("append".to_string(), Value::String(merged));
                Value::Object(obj)
            } else if let Some(text) = obj.get("text").and_then(Value::as_str) {
                let merged = if text.trim().is_empty() {
                    directive.to_string()
                } else {
                    format!("{text}\n\n{directive}")
                };
                obj.insert("text".to_string(), Value::String(merged));
                Value::Object(obj)
            } else {
                obj.insert("append".to_string(), Value::String(directive.to_string()));
                Value::Object(obj)
            }
        }
        Some(_) => Value::String(directive.to_string()),
    }
}

/// Resolves terminal `(BranchTurnStatus, should_auto_land)` when a side-branch turn finishes:
/// - Explicit cancellation (`was_cancelled`) always settles cleanly to `Idle` and never triggers
///   `Error` even if in-flight tool calls were marked `Failed` during cancellation.
/// - Non-cancelled turns that produced zero assistant prose while a tool call failed settle to
///   `Error` and never silently auto-land an empty summary.
/// - `auto_land` only fires when the turn succeeded without cancellation, the branch is still
///   active, no disposal is pending, and non-empty assistant prose was produced.
#[allow(clippy::too_many_arguments)]
pub(crate) fn resolve_branch_turn_completion(
    should_err: bool,
    has_prompt_err: bool,
    was_cancelled: bool,
    is_still_active: bool,
    auto_land: bool,
    has_pending_disposal: bool,
    has_assistant_reply: bool,
    has_failed_tool_only: bool,
) -> (BranchTurnStatus, bool) {
    let next_turn_status =
        if should_err || (!was_cancelled && is_still_active && has_failed_tool_only) {
            BranchTurnStatus::Error
        } else {
            BranchTurnStatus::Idle
        };
    let can_auto_land = auto_land
        && !has_prompt_err
        && !was_cancelled
        && !has_pending_disposal
        && is_still_active
        && has_assistant_reply;
    (next_turn_status, can_auto_land)
}

#[cfg(test)]
mod completion_tests {
    use super::*;

    #[test]
    fn cancelled_tool_turn_never_becomes_error_or_auto_lands() {
        let (status, land) = resolve_branch_turn_completion(
            false, // should_err
            false, // has_prompt_err
            true,  // was_cancelled
            true,  // is_still_active
            true,  // auto_land
            false, // has_pending_disposal
            false, // has_assistant_reply
            true,  // has_failed_tool_only (tool marked Failed by cancellation)
        );
        assert_eq!(status, BranchTurnStatus::Idle);
        assert!(!land);
    }

    #[test]
    fn denied_tool_without_prose_marks_error_and_blocks_auto_land() {
        let (status, land) =
            resolve_branch_turn_completion(false, false, false, true, true, false, false, true);
        assert_eq!(status, BranchTurnStatus::Error);
        assert!(!land);
    }

    #[test]
    fn normal_reply_marks_idle_and_auto_lands() {
        let (status, land) =
            resolve_branch_turn_completion(false, false, false, true, true, false, true, false);
        assert_eq!(status, BranchTurnStatus::Idle);
        assert!(land);
    }
}
