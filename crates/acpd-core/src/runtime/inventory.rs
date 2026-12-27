//! Node registration, inventory broadcasts, project records, and agent capability projection.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::Ordering;

use serde_json::json;
use uuid::Uuid;

use crate::acp::{AvailableCommand, ConfigOption};
use crate::hub::{
    AgentAuthStatus, AgentDescriptor, Envelope, NodeCapabilities, NodeHeartbeat, NodeInventory,
    NodeKind, NodeRegister, NodeStatus, ProjectAddRequest, ProjectRecord, ProjectRemoveRequest,
    ProjectUpdateRequest, ProjectsListResult, SessionHeader, SessionStatus,
};
use crate::process::resolve_executable;
use crate::provider::ProviderManifest;
use crate::{now_rfc3339, HUB_PROTOCOL_VERSION};

use super::{current_platform, new_msg_id, AcpdEngine};

impl AcpdEngine {
    /// Builds the `node.register` envelope including agents, projects, and live/hydrated session headers.
    pub async fn build_node_register_envelope(&self) -> Envelope {
        let projects = self.inner.projects.lock().await.clone();
        let agents = self.inner.agents.lock().await.clone();
        let mut sessions: Vec<SessionHeader> = self
            .inner
            .sessions
            .lock()
            .await
            .values()
            .map(|s| s.state.header.clone())
            .collect();
        sort_session_headers(&mut sessions);

        let mut capabilities = NodeCapabilities::default();
        if self.inner.config.node_kind == NodeKind::AcpdDaemon {
            capabilities.supports_local_shell = false;
            capabilities.supports_fts_search = false;
        }
        let payload = NodeRegister {
            node_id: self.inner.config.node_id.clone(),
            name: self.inner.config.node_name.clone(),
            kind: self.inner.config.node_kind,
            platform: current_platform(),
            arch: Some(std::env::consts::ARCH.to_string()),
            hostname: std::env::var("COMPUTERNAME")
                .or_else(|_| std::env::var("HOSTNAME"))
                .ok(),
            app_version: env!("CARGO_PKG_VERSION").to_string(),
            protocol_version: HUB_PROTOCOL_VERSION,
            capabilities,
            agents,
            active_workspace_path: None,
            active_session_id: None,
            projects,
            sessions,
        };
        let mut env = Envelope::new(
            new_msg_id(),
            "node.register",
            now_rfc3339(),
            serde_json::to_value(payload).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        env
    }

    /// Builds a `node.inventory` envelope reflecting current projects, sessions, and agents.
    pub async fn build_node_inventory_envelope(&self) -> Envelope {
        self.build_node_inventory_envelope_with_agents(true).await
    }

    /// Builds an incremental `node.inventory` envelope that omits `agents` unless agent
    /// descriptors changed since the previous broadcast (O(1) dirty flag check).
    pub(super) async fn build_incremental_inventory_envelope(&self) -> Envelope {
        let include_agents = self.inner.agents_dirty.swap(false, Ordering::AcqRel);
        self.build_node_inventory_envelope_with_agents(include_agents)
            .await
    }

    async fn build_node_inventory_envelope_with_agents(&self, include_agents: bool) -> Envelope {
        let projects = self.inner.projects.lock().await.clone();
        let agents = if include_agents {
            self.inner.agents.lock().await.clone()
        } else {
            Vec::new()
        };
        let mut sessions: Vec<SessionHeader> = self
            .inner
            .sessions
            .lock()
            .await
            .values()
            .map(|s| s.state.header.clone())
            .collect();
        sort_session_headers(&mut sessions);
        let payload = NodeInventory {
            node_id: self.inner.config.node_id.clone(),
            active_workspace_path: None,
            active_session_id: None,
            projects,
            sessions,
            agents,
        };
        let mut env = Envelope::new(
            new_msg_id(),
            "node.inventory",
            now_rfc3339(),
            serde_json::to_value(payload).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        env
    }

    /// Caches live ACP capabilities observed during `provider.probe` or `session/new`
    /// onto the matching `AgentDescriptor` and flips `agents_dirty` when updated.
    pub(super) async fn cache_agent_capabilities(
        &self,
        agent_id: &str,
        config_options: &[ConfigOption],
        model_config_options: Option<BTreeMap<String, Vec<ConfigOption>>>,
        tier_label: Option<String>,
        commands: Option<Vec<AvailableCommand>>,
        supports_native_steer: Option<bool>,
    ) -> bool {
        let mut agents = self.inner.agents.lock().await;
        let Some(agent) = agents.iter_mut().find(|a| a.id == agent_id) else {
            return false;
        };
        let mut changed = false;
        if !config_options.is_empty() && agent.config_options != config_options {
            agent.config_options = config_options.to_vec();
            changed = true;
        }
        if let Some(by_model) = model_config_options {
            let slim = slim_model_config_options(&by_model);
            if !slim.is_empty() && agent.model_config_options != slim {
                agent.model_config_options = slim;
                changed = true;
            }
        }
        if let Some(tier) = tier_label.filter(|t| !t.trim().is_empty()) {
            if agent.tier_label.as_deref() != Some(tier.as_str()) {
                agent.tier_label = Some(tier);
                changed = true;
            }
        }
        if let Some(cmds) = commands {
            if !cmds.is_empty() && agent.available_commands != cmds {
                agent.available_commands = cmds;
                changed = true;
            }
        }
        if let Some(native_steer) = supports_native_steer {
            if agent.supports_native_steer != native_steer {
                agent.supports_native_steer = native_steer;
                changed = true;
            }
        }
        if changed {
            self.inner.agents_dirty.store(true, Ordering::Release);
        }
        changed
    }

    /// Builds a `node.heartbeat` envelope with live session and approval counters.
    pub async fn build_node_heartbeat_envelope(&self) -> Envelope {
        let (active_count, running_count) = {
            let map = self.inner.sessions.lock().await;
            let running = map
                .values()
                .filter(|s| {
                    matches!(
                        s.state.header.status,
                        SessionStatus::Running
                            | SessionStatus::Connecting
                            | SessionStatus::NeedsPermission
                    )
                })
                .count() as u32;
            (map.len() as u32, running)
        };
        let pending_approvals = self.inner.approvals.lock().await.len() as u32;
        let payload = NodeHeartbeat {
            node_id: self.inner.config.node_id.clone(),
            status: NodeStatus::Online,
            uptime_seconds: Some(self.inner.started_at.elapsed().as_secs()),
            active_session_count: active_count,
            running_session_count: running_count,
            pending_approval_count: pending_approvals,
            rss_bytes: None,
        };
        let mut env = Envelope::new(
            new_msg_id(),
            "node.heartbeat",
            now_rfc3339(),
            serde_json::to_value(payload).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        env
    }

    pub(super) async fn handle_projects_list(&self, corr_id: String) {
        let projects = self.inner.projects.lock().await.clone();
        self.emit_typed(
            "projects.list.result",
            Some(corr_id),
            &ProjectsListResult { projects },
        );
    }

    pub(super) async fn handle_projects_add(&self, corr_id: String, req: ProjectAddRequest) {
        let display = req.name.clone().unwrap_or_else(|| {
            PathBuf::from(&req.root_path)
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or(&req.root_path)
                .to_string()
        });
        let project = ProjectRecord {
            id: format!("proj_{}", Uuid::new_v4().simple()),
            root_path: req.root_path.clone(),
            name: req.name,
            display_name: display,
            git_common_dir: None,
            is_git_repo: PathBuf::from(&req.root_path).join(".git").exists(),
            pinned: false,
            exists: PathBuf::from(&req.root_path).exists(),
            session_count: 0,
            workspaces: Vec::new(),
            created_at_ms: Some(chrono::Utc::now().timestamp_millis() as u64),
        };
        self.inner.projects.lock().await.push(project);
        self.emit_ack(corr_id, Some("project_added".to_string()), None);
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    pub(super) async fn handle_projects_update(&self, corr_id: String, req: ProjectUpdateRequest) {
        let mut list = self.inner.projects.lock().await;
        if let Some(proj) = list.iter_mut().find(|p| p.id == req.project_id) {
            if let Some(name) = req.name {
                proj.display_name = name.clone();
                proj.name = Some(name);
            }
            if let Some(pinned) = req.pinned {
                proj.pinned = pinned;
            }
            drop(list);
            self.emit_ack(corr_id, Some("project_updated".to_string()), None);
            self.emit(self.build_incremental_inventory_envelope().await);
        } else {
            self.emit_error(
                corr_id,
                "project_not_found",
                format!("project \"{}\" not found", req.project_id),
            );
        }
    }

    pub(super) async fn handle_projects_remove(&self, corr_id: String, req: ProjectRemoveRequest) {
        self.inner
            .projects
            .lock()
            .await
            .retain(|p| p.id != req.project_id);
        self.emit_ack(corr_id, Some("project_removed".to_string()), None);
        self.emit(self.build_incremental_inventory_envelope().await);
    }
}

/// Sorts session headers deterministically by `updated_at` descending (newest first),
/// breaking ties by `id` ascending.
pub(super) fn sort_session_headers(sessions: &mut [SessionHeader]) {
    sessions.sort_by(|a, b| {
        let ts_a = a
            .updated_at
            .as_deref()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.to_utc());
        let ts_b = b
            .updated_at
            .as_deref()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.to_utc());
        let time_ord = match (ts_a, ts_b) {
            (Some(ta), Some(tb)) => tb.cmp(&ta),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => b.updated_at.as_deref().cmp(&a.updated_at.as_deref()),
        };
        time_ord.then_with(|| a.id.cmp(&b.id))
    });
}

pub(super) fn probe_agents(manifests: &[ProviderManifest]) -> Vec<AgentDescriptor> {
    let empty_env = BTreeMap::new();
    manifests
        .iter()
        .map(|m| {
            let fallbacks = if cfg!(windows) {
                &m.fallback_search_paths.windows
            } else {
                &m.fallback_search_paths.unix
            };
            let installed =
                resolve_executable(&m.launch.command, fallbacks, Some(&empty_env)).is_some();
            AgentDescriptor {
                id: m.id.clone(),
                name: m.name.clone(),
                provider_kind: m.provider_kind,
                is_built_in: m.is_built_in,
                installed,
                version: None,
                auth_status: AgentAuthStatus::Unknown,
                tier_label: None,
                supports_subscription_quota: m.capabilities.supports_subscription_quota,
                supports_native_steer: false,
                native_auto_compact_env_var: m
                    .extensions
                    .compaction
                    .auto_compact_env_var
                    .clone()
                    .filter(|s| !s.trim().is_empty()),
                native_auto_compact_supports_percent: m.extensions.compaction.env_supports_percent,
                config_options: Vec::new(),
                available_commands: Vec::new(),
                model_config_options: BTreeMap::new(),
            }
        })
        .collect()
}

pub(super) fn is_model_config_option(opt: &ConfigOption) -> bool {
    opt.category
        .as_deref()
        .is_some_and(|c| c.eq_ignore_ascii_case("model"))
        || opt.id.eq_ignore_ascii_case("model")
}

pub(super) fn is_thought_config_option(opt: &ConfigOption) -> bool {
    let cat = opt.category.as_deref().unwrap_or("");
    cat.eq_ignore_ascii_case("thought_level")
        || opt.id.eq_ignore_ascii_case("thought_level")
        || opt.id.eq_ignore_ascii_case("reasoning_effort")
        || opt.id.eq_ignore_ascii_case("thinking_level")
}

pub(super) fn is_mode_config_option(opt: &ConfigOption) -> bool {
    opt.category
        .as_deref()
        .is_some_and(|c| c.eq_ignore_ascii_case("mode"))
        || opt.id.eq_ignore_ascii_case("mode")
}

pub(super) fn slim_model_config_options(
    by_model: &BTreeMap<String, Vec<ConfigOption>>,
) -> BTreeMap<String, Vec<ConfigOption>> {
    let mut out = BTreeMap::new();
    for (model_id, opts) in by_model {
        let non_model: Vec<ConfigOption> = opts
            .iter()
            .filter(|o| !is_model_config_option(o))
            .cloned()
            .collect();
        if !non_model.is_empty() {
            out.insert(model_id.clone(), non_model);
        }
    }
    out
}

pub(super) fn project_config_options_for_model(
    base: &[ConfigOption],
    model_overrides: &BTreeMap<String, Vec<ConfigOption>>,
    model_id: Option<&str>,
) -> Vec<ConfigOption> {
    let mut projected = base.to_vec();
    let Some(mid) = model_id else {
        return projected;
    };
    if let Some(overrides) = model_overrides.get(mid) {
        for ov in overrides {
            if is_model_config_option(ov) {
                continue;
            }
            if let Some(existing) = projected.iter_mut().find(|o| o.id == ov.id) {
                *existing = ov.clone();
            } else {
                projected.push(ov.clone());
            }
        }
    }
    projected
}

pub(super) fn apply_preferences_to_config_options(
    options: &mut [ConfigOption],
    model_id: Option<&str>,
    thought_level: Option<&str>,
    mode_id: Option<&str>,
) {
    for opt in options.iter_mut() {
        if let Some(m) = model_id {
            if is_model_config_option(opt) {
                opt.current_value = m.to_string();
                continue;
            }
        }
        if let Some(t) = thought_level {
            if is_thought_config_option(opt) {
                opt.current_value = t.to_string();
                continue;
            }
        }
        if let Some(mode) = mode_id {
            if is_mode_config_option(opt) {
                opt.current_value = mode.to_string();
            }
        }
    }
}

pub(super) fn merge_preserved_agent_capabilities(
    previous: &[AgentDescriptor],
    mut refreshed: Vec<AgentDescriptor>,
) -> Vec<AgentDescriptor> {
    for agent in &mut refreshed {
        if let Some(prev) = previous.iter().find(|p| p.id == agent.id) {
            if agent.config_options.is_empty() {
                agent.config_options = prev.config_options.clone();
            }
            if agent.model_config_options.is_empty() {
                agent.model_config_options = prev.model_config_options.clone();
            }
            if agent.available_commands.is_empty() {
                agent.available_commands = prev.available_commands.clone();
            }
            if agent.tier_label.is_none() {
                agent.tier_label = prev.tier_label.clone();
            }
            if agent.version.is_none() {
                agent.version = prev.version.clone();
            }
        }
    }
    refreshed
}
