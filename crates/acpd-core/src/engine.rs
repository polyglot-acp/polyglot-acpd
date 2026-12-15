//! Full Polyglot Node/Hub Protocol v1 stateless-disk compute runtime (`AcpdEngine`).
//!
//! Shared identically by:
//! - `acpd-daemon` (headless AF_UNIX UDS / loopback WS backend for `polyglot-server`)
//! - `acpd-ffi` (zero-IPC-hop embedded runtime for `polyglot-client` Desktop)
//!
//! Architectural invariant: `acpd-core` holds **no disk database** (no SQLite). Durable session
//! storage, FTS indexing, and cloud sync belong to the Control Plane / Host, which hydrates cold
//! sessions via `session.hydrate` and persists normalized `session.delta` / `AffinitiesReplace`
//! events to its own store (local Desktop SQLite, pure-Go SQLite, or PostgreSQL).

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::{broadcast, mpsc, oneshot, Mutex, Notify};
use tracing::{debug, warn};
use uuid::Uuid;

use crate::acp::{
    encode_grok_ask_user_response, error_codes, normalize_grok_ask_user_question,
    parse_session_update, AvailableCommand, ConfigOption, ContentBlock, ElicitationRequest,
    ElicitationResponse, GrokAskUserQuestionParams, InitializeResult, JsonRpcError,
    PermissionOption, PermissionRequest, SessionUpdateNotification,
};
use crate::client::AcpClient;
use crate::coalescer::DeltaCoalescer;
use crate::error::{AcpdError, Result};
use crate::hub::{
    AckPayload, AgentActivityState, AgentAuthStatus, AgentDescriptor, ApprovalDecideRequest,
    ApprovalKind, ApprovalOutcome, ApprovalRequestedEvent, ApprovalResolvedEvent,
    ComposerAttachmentKind, Envelope, ErrorPayload, NodeCapabilities, NodeHeartbeat, NodeInventory,
    NodeKind, NodeRegister, NodeStatus, PendingPermissionPayload, PlatformKind, ProjectAddRequest,
    ProjectRecord, ProjectRemoveRequest, ProjectUpdateRequest, PromptAttachmentInput,
    PromptAttachmentSummary, PromptCancelRequest, PromptDispatchMode, PromptQueueControlRequest,
    PromptSendRequest, ProviderAffinityRecord, ProviderAuthCancelRequest, ProviderAuthRequest,
    ProviderLogoutRequest, ProviderProbeRequest, ProviderQueryRequest, ProviderRemoveRequest,
    ProviderUpsertRequest, QueuedPromptRecord, SendToSessionRequest, SessionConfigSetRequest,
    SessionCreateRequest, SessionDiffsReadRequest, SessionDiffsResult, SessionDisconnectRequest,
    SessionEntryAppendRequest, SessionForkRequest, SessionGoalControlRequest, SessionHeader,
    SessionHydrateRequest, SessionIdRequest, SessionSearchHit, SessionSearchRequest,
    SessionSearchResult, SessionSnapshotEvent, SessionStatus, SessionSubscribeRequest,
    SessionSwitchProviderRequest, SessionUnsubscribeRequest, SessionUpdateRequest,
    TranscriptDeltaOp, TranscriptEntry,
};
use crate::process::{resolve_executable, ManagedChild, SpawnConfig};
use crate::provider::{
    load_providers_from_dir, ConfigSlotsConfig, LaunchConfig, PlatformSearchPaths,
    ProviderAuthConfig, ProviderCapabilities, ProviderExtensions, ProviderManifest,
};
use crate::reducer::{entry_id_of, entry_searchable_text, SessionState};
use crate::sync::{DeltaRingBuffer, IdempotencyWindow, ReplayDecision};
use crate::transport::{JsonRpcPeer, PeerEvent, RequestResponder};
use crate::{now_rfc3339, DEFAULT_DELTA_COALESCE_WINDOW_MS, HUB_PROTOCOL_VERSION};

const MAX_DELEGATION_DEPTH: usize = 5;
const BYPASS_PERMISSIONS_MODE_ID: &str = "bypass-permissions";

/// Result of opening a live ACP transport connection for a provider.
pub struct ConnectedTransport {
    pub peer: JsonRpcPeer,
    pub events: mpsc::Receiver<PeerEvent>,
    pub child: Option<ManagedChild>,
    pub stderr: Option<mpsc::Receiver<String>>,
}

/// Pluggable transport factory allowing real OS subprocesses in production and in-memory duplex
/// agents in deterministic tests.
pub trait AgentTransportFactory: Send + Sync {
    fn connect<'a>(
        &'a self,
        manifest: &'a ProviderManifest,
        working_dir: &'a str,
        env_overrides: &'a BTreeMap<String, String>,
    ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>>;
}

/// Production transport factory spawning provider CLIs via [`ManagedChild`] (Win32 Job Objects / Unix pgid).
pub struct ProcessTransportFactory;

impl AgentTransportFactory for ProcessTransportFactory {
    fn connect<'a>(
        &'a self,
        manifest: &'a ProviderManifest,
        working_dir: &'a str,
        env_overrides: &'a BTreeMap<String, String>,
    ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
        Box::pin(async move {
            let fallback_paths = if cfg!(windows) {
                manifest.fallback_search_paths.windows.clone()
            } else {
                manifest.fallback_search_paths.unix.clone()
            };
            let mut merged_env = manifest.launch.env_templates.clone();
            for (k, v) in env_overrides {
                merged_env.insert(k.clone(), v.clone());
            }
            let config = SpawnConfig {
                command: manifest.launch.command.clone(),
                args: manifest.launch.args.clone(),
                working_dir: (!working_dir.trim().is_empty()).then(|| PathBuf::from(working_dir)),
                env: merged_env,
                fallback_search_paths: fallback_paths,
            };
            let mut child = ManagedChild::spawn(&config)?;
            let stdin = child
                .take_stdin()
                .ok_or_else(|| AcpdError::Transport("child stdin unavailable".to_string()))?;
            let stdout = child
                .take_stdout()
                .ok_or_else(|| AcpdError::Transport("child stdout unavailable".to_string()))?;
            let stderr_rx = if let Some(stderr) = child.take_stderr() {
                let provider_id = manifest.id.clone();
                let (tx, rx) = mpsc::channel::<String>(256);
                tokio::spawn(async move {
                    use tokio::io::{AsyncBufReadExt, BufReader};
                    let mut reader = BufReader::new(stderr);
                    let mut line = String::new();
                    while let Ok(n) = reader.read_line(&mut line).await {
                        if n == 0 {
                            break;
                        }
                        let trimmed = line.trim_end().to_string();
                        debug!(provider = %provider_id, stderr = %trimmed, "agent stderr");
                        let _ = tx.try_send(trimmed);
                        line.clear();
                    }
                });
                Some(rx)
            } else {
                None
            };
            let (peer, events) = JsonRpcPeer::spawn(stdout, stdin);
            Ok(ConnectedTransport {
                peer,
                events,
                child: Some(child),
                stderr: stderr_rx,
            })
        })
    }
}

/// Configuration for creating a stateless-disk [`AcpdEngine`].
#[derive(Clone)]
pub struct EngineConfig {
    pub node_id: String,
    pub node_name: String,
    pub node_kind: NodeKind,
    pub providers_dir: Option<PathBuf>,
    pub manifests: Vec<ProviderManifest>,
    pub coalesce_window_ms: u32,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            node_id: "acpd-local".to_string(),
            node_name: "Polyglot ACP Daemon".to_string(),
            node_kind: NodeKind::AcpdDaemon,
            providers_dir: None,
            manifests: Vec::new(),
            coalesce_window_ms: DEFAULT_DELTA_COALESCE_WINDOW_MS,
        }
    }
}

#[derive(Debug, Clone)]
struct QueuedPrompt {
    id: String,
    prompt: String,
    blocks: Vec<ContentBlock>,
    attachments: Vec<PromptAttachmentSummary>,
    invoked_skill_label: Option<String>,
    compat_notice: Option<String>,
    workflow_mode_name: Option<String>,
    sender_device_name: Option<String>,
    source_session_id: Option<String>,
    source_session_title: Option<String>,
    delegation_depth: Option<u32>,
    delegation_chain: Vec<String>,
    created_at: String,
}

impl QueuedPrompt {
    fn to_record(&self) -> QueuedPromptRecord {
        QueuedPromptRecord {
            id: self.id.clone(),
            text: self.prompt.clone(),
            blocks: self.blocks.clone(),
            attachments: self.attachments.clone(),
            workflow_mode_name: self.workflow_mode_name.clone(),
            sender_device_name: self.sender_device_name.clone(),
            source_session_id: self.source_session_id.clone(),
            source_session_title: self.source_session_title.clone(),
            delegation_depth: self.delegation_depth,
            delegation_chain: self.delegation_chain.clone(),
            created_at: Some(self.created_at.clone()),
        }
    }

    fn from_record(rec: QueuedPromptRecord) -> Self {
        Self {
            id: rec.id,
            prompt: rec.text,
            blocks: rec.blocks,
            attachments: rec.attachments,
            invoked_skill_label: None,
            compat_notice: None,
            workflow_mode_name: rec.workflow_mode_name,
            sender_device_name: rec.sender_device_name,
            source_session_id: rec.source_session_id,
            source_session_title: rec.source_session_title,
            delegation_depth: rec.delegation_depth,
            delegation_chain: rec.delegation_chain,
            created_at: rec.created_at.unwrap_or_else(now_rfc3339),
        }
    }
}

enum ApprovalResponderKind {
    Permission,
    Elicitation,
    GrokAskUser { question_keys: Vec<String> },
}

struct PendingApprovalEntry {
    event: ApprovalRequestedEvent,
    responder: RequestResponder,
    kind: ApprovalResponderKind,
}

struct LiveAgentHandle {
    client: AcpClient,
    #[allow(dead_code)]
    init_result: InitializeResult,
    child: Option<ManagedChild>,
}

struct ManagedSession {
    state: SessionState,
    live: Option<LiveAgentHandle>,
    coalescer: DeltaCoalescer,
    delta_ring: DeltaRingBuffer,
    idempotency: IdempotencyWindow,
    provider_affinities: BTreeMap<String, ProviderAffinityRecord>,
    mcp_servers: Vec<Value>,
    system_prompt: Option<Value>,
    env_overrides: BTreeMap<String, String>,
    bypass_permissions: bool,
    preferred_model_id: Option<String>,
    preferred_thought_level: Option<String>,
    preferred_mode_id: Option<String>,
    queued_prompts: VecDeque<QueuedPrompt>,
    is_queue_paused: bool,
    queue_pause_reason: Option<String>,
    pending_handoff_context: Option<String>,
    hydrated_fallback_summary: Option<String>,
    replaying_load: bool,
    subscribers: u32,
}

impl ManagedSession {
    fn new(
        state: SessionState,
        coalesce_window_ms: u32,
        mcp_servers: Vec<Value>,
        system_prompt: Option<Value>,
        env_overrides: BTreeMap<String, String>,
        bypass_permissions: bool,
    ) -> Self {
        Self {
            state,
            live: None,
            coalescer: DeltaCoalescer::new(coalesce_window_ms),
            delta_ring: DeltaRingBuffer::default(),
            idempotency: IdempotencyWindow::default(),
            provider_affinities: BTreeMap::new(),
            mcp_servers,
            system_prompt,
            env_overrides,
            bypass_permissions,
            preferred_model_id: None,
            preferred_thought_level: None,
            preferred_mode_id: None,
            queued_prompts: VecDeque::new(),
            is_queue_paused: false,
            queue_pause_reason: None,
            pending_handoff_context: None,
            hydrated_fallback_summary: None,
            replaying_load: false,
            subscribers: 0,
        }
    }

    fn queue_records(&self) -> Vec<QueuedPromptRecord> {
        self.queued_prompts
            .iter()
            .map(QueuedPrompt::to_record)
            .collect()
    }

    fn queue_replace_op(&self) -> TranscriptDeltaOp {
        TranscriptDeltaOp::QueueReplace {
            queued_prompts: self.queue_records(),
            is_paused: self.is_queue_paused,
            pause_reason: self.queue_pause_reason.clone(),
        }
    }

    fn affinities_replace_op(&self) -> TranscriptDeltaOp {
        TranscriptDeltaOp::AffinitiesReplace {
            provider_affinities: self.provider_affinities.clone(),
            acp_session_id: self.state.acp_session_id.clone(),
        }
    }
}

struct EngineInner {
    config: EngineConfig,
    started_at: Instant,
    manifests: Mutex<Vec<ProviderManifest>>,
    agents: Mutex<Vec<AgentDescriptor>>,
    agents_dirty: AtomicBool,
    transport_factory: Arc<dyn AgentTransportFactory>,
    outbound_tx: broadcast::Sender<Envelope>,
    projects: Mutex<Vec<ProjectRecord>>,
    sessions: Mutex<HashMap<String, ManagedSession>>,
    approvals: Mutex<HashMap<String, PendingApprovalEntry>>,
    auth_cancels: Mutex<HashMap<String, oneshot::Sender<()>>>,
    flush_notify: Arc<Notify>,
    flush_pending: AtomicBool,
}

impl Drop for EngineInner {
    fn drop(&mut self) {
        self.flush_notify.notify_one();
    }
}

/// Unified stateless-disk Rust ACP Engine speaking Polyglot Node/Hub Protocol v1.
#[derive(Clone)]
pub struct AcpdEngine {
    inner: Arc<EngineInner>,
}

impl AcpdEngine {
    /// Initializes an [`AcpdEngine`] with the production process transport factory.
    pub async fn new(config: EngineConfig) -> Result<Self> {
        Self::with_transport_factory(config, Arc::new(ProcessTransportFactory)).await
    }

    /// Initializes an [`AcpdEngine`] with a custom [`AgentTransportFactory`].
    pub async fn with_transport_factory(
        config: EngineConfig,
        transport_factory: Arc<dyn AgentTransportFactory>,
    ) -> Result<Self> {
        let manifests = if !config.manifests.is_empty() {
            config.manifests.clone()
        } else if let Some(dir) = &config.providers_dir {
            load_providers_from_dir(dir)?
        } else {
            Vec::new()
        };

        let agents = probe_agents(&manifests);
        let (outbound_tx, _) = broadcast::channel(4096);
        let flush_notify = Arc::new(Notify::new());
        let engine = Self {
            inner: Arc::new(EngineInner {
                config,
                started_at: Instant::now(),
                manifests: Mutex::new(manifests),
                agents: Mutex::new(agents),
                agents_dirty: AtomicBool::new(false),
                transport_factory,
                outbound_tx,
                projects: Mutex::new(Vec::new()),
                sessions: Mutex::new(HashMap::new()),
                approvals: Mutex::new(HashMap::new()),
                auth_cancels: Mutex::new(HashMap::new()),
                flush_notify: Arc::clone(&flush_notify),
                flush_pending: AtomicBool::new(false),
            }),
        };

        // Event-driven coalescer flusher: parks with 0 Hz wakeups while idle,
        // wakes immediately when deltas buffer, and drains at `window_ms` until quiet.
        let weak_inner = Arc::downgrade(&engine.inner);
        let window = Duration::from_millis(engine.inner.config.coalesce_window_ms.max(4) as u64);
        tokio::spawn(async move {
            loop {
                {
                    let Some(inner) = weak_inner.upgrade() else {
                        break;
                    };
                    if !inner.flush_pending.swap(false, Ordering::AcqRel) {
                        drop(inner);
                        flush_notify.notified().await;
                        let Some(inner) = weak_inner.upgrade() else {
                            break;
                        };
                        inner.flush_pending.store(false, Ordering::Release);
                    }
                }
                loop {
                    tokio::time::sleep(window).await;
                    let Some(inner) = weak_inner.upgrade() else {
                        return;
                    };
                    let flusher = AcpdEngine {
                        inner: Arc::clone(&inner),
                    };
                    let any_remaining = flusher.flush_due_deltas().await;
                    if !any_remaining && !inner.flush_pending.swap(false, Ordering::AcqRel) {
                        break;
                    }
                }
            }
        });

        Ok(engine)
    }

    /// Subscribes to outbound Node/Hub Protocol v1 [`Envelope`] events emitted by this engine.
    pub fn subscribe_events(&self) -> broadcast::Receiver<Envelope> {
        self.inner.outbound_tx.subscribe()
    }

    pub fn node_id(&self) -> &str {
        &self.inner.config.node_id
    }

    pub async fn manifests_snapshot(&self) -> Vec<ProviderManifest> {
        self.inner.manifests.lock().await.clone()
    }

    /// Builds the `node.register` envelope including agents, projects, and live/hydrated session headers.
    pub async fn build_node_register_envelope(&self) -> Envelope {
        let projects = self.inner.projects.lock().await.clone();
        let agents = self.inner.agents.lock().await.clone();
        let sessions: Vec<SessionHeader> = self
            .inner
            .sessions
            .lock()
            .await
            .values()
            .map(|s| s.state.header.clone())
            .collect();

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
    async fn build_incremental_inventory_envelope(&self) -> Envelope {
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
        let sessions: Vec<SessionHeader> = self
            .inner
            .sessions
            .lock()
            .await
            .values()
            .map(|s| s.state.header.clone())
            .collect();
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
    async fn cache_agent_capabilities(
        &self,
        agent_id: &str,
        config_options: &[ConfigOption],
        model_config_options: Option<BTreeMap<String, Vec<ConfigOption>>>,
        tier_label: Option<String>,
        commands: Option<Vec<AvailableCommand>>,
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

    /// Handles an incoming Polyglot Node/Hub Protocol v1 [`Envelope`] and emits any correlated
    /// replies, snapshots, deltas, or inventory broadcasts to subscribers.
    pub async fn handle_envelope(&self, env: Envelope) {
        let corr_id = env
            .correlation_id
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| env.id.clone());

        match env.message_type.as_str() {
            "ack" | "node.presence" | "node.heartbeat" | "approval.resolved" => {}
            "projects.list" => {
                let projects = self.inner.projects.lock().await.clone();
                let mut reply = Envelope::new(
                    new_msg_id(),
                    "projects.list.result",
                    now_rfc3339(),
                    json!({ "projects": projects }),
                );
                reply.node_id = Some(self.inner.config.node_id.clone());
                reply.correlation_id = Some(corr_id);
                self.emit(reply);
            }
            "projects.add" => match serde_json::from_value::<ProjectAddRequest>(env.payload) {
                Ok(req) => {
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
                Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
            },
            "projects.update" => {
                match serde_json::from_value::<ProjectUpdateRequest>(env.payload) {
                    Ok(req) => {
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
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "projects.remove" => {
                match serde_json::from_value::<ProjectRemoveRequest>(env.payload) {
                    Ok(req) => {
                        self.inner
                            .projects
                            .lock()
                            .await
                            .retain(|p| p.id != req.project_id);
                        self.emit_ack(corr_id, Some("project_removed".to_string()), None);
                        self.emit(self.build_incremental_inventory_envelope().await);
                    }
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "session.list" => {
                let sessions: Vec<SessionHeader> = self
                    .inner
                    .sessions
                    .lock()
                    .await
                    .values()
                    .map(|s| s.state.header.clone())
                    .collect();
                let mut reply = Envelope::new(
                    new_msg_id(),
                    "session.list.result",
                    now_rfc3339(),
                    json!({ "sessions": sessions }),
                );
                reply.node_id = Some(self.inner.config.node_id.clone());
                reply.correlation_id = Some(corr_id);
                self.emit(reply);
            }
            "session.create" => match serde_json::from_value::<SessionCreateRequest>(env.payload) {
                Ok(req) => self.handle_session_create(corr_id, req).await,
                Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
            },
            "session.hydrate" => {
                match serde_json::from_value::<SessionHydrateRequest>(env.payload) {
                    Ok(req) => self.handle_session_hydrate(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "session.update" => match serde_json::from_value::<SessionUpdateRequest>(env.payload) {
                Ok(req) => self.handle_session_update(corr_id, req).await,
                Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
            },
            "session.delete" => match serde_json::from_value::<SessionIdRequest>(env.payload) {
                Ok(req) => self.handle_session_delete(corr_id, req).await,
                Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
            },
            "session.disconnect" => {
                match serde_json::from_value::<SessionDisconnectRequest>(env.payload) {
                    Ok(req) => self.handle_session_disconnect(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "session.fork" => match serde_json::from_value::<SessionForkRequest>(env.payload) {
                Ok(req) => self.handle_session_fork(corr_id, req).await,
                Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
            },
            "session.switch_provider" => {
                match serde_json::from_value::<SessionSwitchProviderRequest>(env.payload) {
                    Ok(req) => self.handle_session_switch_provider(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "session.goal.control" => {
                match serde_json::from_value::<SessionGoalControlRequest>(env.payload) {
                    Ok(req) => self.handle_session_goal_control(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "session.entry.append" => {
                match serde_json::from_value::<SessionEntryAppendRequest>(env.payload) {
                    Ok(req) => self.handle_session_entry_append(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "session.diffs.read" => {
                match serde_json::from_value::<SessionDiffsReadRequest>(env.payload) {
                    Ok(req) => self.handle_session_diffs_read(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "session.subscribe" => {
                match serde_json::from_value::<SessionSubscribeRequest>(env.payload) {
                    Ok(req) => self.handle_session_subscribe(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "session.unsubscribe" => {
                match serde_json::from_value::<SessionUnsubscribeRequest>(env.payload) {
                    Ok(req) => {
                        let mut map = self.inner.sessions.lock().await;
                        if let Some(sess) = map.get_mut(&req.session_id) {
                            sess.subscribers = sess.subscribers.saturating_sub(1);
                        }
                    }
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "session.config.set" => {
                match serde_json::from_value::<SessionConfigSetRequest>(env.payload) {
                    Ok(req) => self.handle_session_config_set(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "prompt.send" | "session.prompt" => {
                match serde_json::from_value::<PromptSendRequest>(env.payload) {
                    Ok(req) => self.handle_prompt_send(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "prompt.cancel" => match serde_json::from_value::<PromptCancelRequest>(env.payload) {
                Ok(req) => self.handle_prompt_cancel(corr_id, req).await,
                Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
            },
            "prompt.queue.control" => {
                match serde_json::from_value::<PromptQueueControlRequest>(env.payload) {
                    Ok(req) => self.handle_prompt_queue_control(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "approval.decide" | "approval.decision" => {
                match serde_json::from_value::<ApprovalDecideRequest>(env.payload) {
                    Ok(req) => self.handle_approval_decide(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "orchestration.send_to_session" | "session.dispatch" => {
                match serde_json::from_value::<SendToSessionRequest>(env.payload) {
                    Ok(req) => self.handle_send_to_session(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "session.search" => match serde_json::from_value::<SessionSearchRequest>(env.payload) {
                Ok(req) => self.handle_session_search_in_memory(corr_id, req).await,
                Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
            },
            "providers.upsert" => {
                match serde_json::from_value::<ProviderUpsertRequest>(env.payload) {
                    Ok(req) => self.handle_provider_upsert(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "providers.remove" => {
                match serde_json::from_value::<ProviderRemoveRequest>(env.payload) {
                    Ok(req) => self.handle_provider_remove(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "provider.probe" => match serde_json::from_value::<ProviderProbeRequest>(env.payload) {
                Ok(req) => {
                    let engine = self.clone();
                    tokio::spawn(async move {
                        engine.handle_provider_probe(corr_id, req).await;
                    });
                }
                Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
            },
            "provider.auth" => match serde_json::from_value::<ProviderAuthRequest>(env.payload) {
                Ok(req) => {
                    let engine = self.clone();
                    tokio::spawn(async move {
                        engine.handle_provider_auth(corr_id, req).await;
                    });
                }
                Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
            },
            "provider.auth.cancel" => {
                match serde_json::from_value::<ProviderAuthCancelRequest>(env.payload) {
                    Ok(req) => {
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
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "provider.logout" => {
                match serde_json::from_value::<ProviderLogoutRequest>(env.payload) {
                    Ok(req) => {
                        let engine = self.clone();
                        tokio::spawn(async move {
                            engine.handle_provider_logout(corr_id, req).await;
                        });
                    }
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "provider.query" => match serde_json::from_value::<ProviderQueryRequest>(env.payload) {
                Ok(req) => {
                    let engine = self.clone();
                    tokio::spawn(async move {
                        engine.handle_provider_query(corr_id, req).await;
                    });
                }
                Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
            },
            "session.shell" | "shell.highlight" | "shell.complete" | "node.skills.list"
            | "node.file.read" | "node.file.write" | "node.mcp.call" => {
                self.emit_error(
                    corr_id,
                    "unsupported_in_headless_acpd",
                    format!(
                        "headless acpd does not implement desktop host RPC \"{}\"",
                        env.message_type
                    ),
                );
            }
            other => {
                self.emit_error(
                    corr_id,
                    "unsupported_type",
                    format!("acpd does not handle message type \"{other}\""),
                );
            }
        }
    }

    /// Cleanly terminates all running child agent subprocesses.
    pub async fn shutdown(&self) {
        let mut sessions = self.inner.sessions.lock().await;
        for sess in sessions.values_mut() {
            if let Some(mut live) = sess.live.take() {
                live.client.close().await;
                if let Some(mut child) = live.child.take() {
                    child.kill_tree().await;
                }
            }
        }
    }

    async fn handle_session_create(&self, corr_id: String, req: SessionCreateRequest) {
        let default_agent = {
            let manifests = self.inner.manifests.lock().await;
            manifests
                .first()
                .map(|m| m.id.clone())
                .unwrap_or_else(|| "agy".to_string())
        };
        let agent_id = req
            .agent_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(default_agent);
        let workspace_path = req.workspace_path.unwrap_or_default();
        if req.create_folder_if_missing && !workspace_path.trim().is_empty() {
            let _ = std::fs::create_dir_all(&workspace_path);
        }
        let explicit_title = req
            .title
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let title = explicit_title
            .clone()
            .unwrap_or_else(|| "New Session".to_string());
        let session_id = req
            .session_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("sess_{}", Uuid::new_v4().simple()));
        let now = now_rfc3339();

        let preferred_model_id = req
            .model_id
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let preferred_thought_level = req
            .thought_level
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let preferred_mode_id = req
            .mode_id
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let bypass_permissions = req.bypass_permissions
            || preferred_mode_id.as_deref() == Some(BYPASS_PERMISSIONS_MODE_ID);

        let mut state = SessionState::new(
            session_id.clone(),
            Some(self.inner.config.node_id.clone()),
            req.project_id,
            workspace_path,
            agent_id.clone(),
            title,
            &now,
        );
        if let Some(custom) = explicit_title.filter(|t| !crate::reducer::is_placeholder_title(t)) {
            state.header.custom_title = Some(custom);
        }
        if !req.config_options.is_empty() {
            state.config_options = req.config_options;
        } else {
            let cached_agent = {
                let agents = self.inner.agents.lock().await;
                agents.iter().find(|a| a.id == agent_id).cloned()
            };
            if let Some(agent) = cached_agent {
                if !agent.config_options.is_empty() {
                    state.config_options = project_config_options_for_model(
                        &agent.config_options,
                        &agent.model_config_options,
                        preferred_model_id.as_deref(),
                    );
                }
                if req.available_commands.is_empty() && !agent.available_commands.is_empty() {
                    state.available_commands = agent.available_commands;
                }
            }
        }
        if !req.available_commands.is_empty() {
            state.available_commands = req.available_commands;
        }
        apply_preferences_to_config_options(
            &mut state.config_options,
            preferred_model_id.as_deref(),
            preferred_thought_level.as_deref(),
            preferred_mode_id.as_deref(),
        );
        if !state.config_options.is_empty() {
            state.refresh_header_config_fields();
        }
        if let Some(ref m) = preferred_model_id {
            state.header.current_model_id = Some(m.clone());
        }
        if bypass_permissions {
            state.header.current_mode_id = Some(BYPASS_PERMISSIONS_MODE_ID.to_string());
        } else if let Some(ref mode) = preferred_mode_id {
            state.header.current_mode_id = Some(mode.clone());
        }
        let header = state.header.clone();

        {
            let mut managed = ManagedSession::new(
                state,
                self.inner.config.coalesce_window_ms,
                req.mcp_servers,
                req.system_prompt,
                req.env_overrides,
                bypass_permissions,
            );
            managed.preferred_model_id = preferred_model_id;
            managed.preferred_thought_level = preferred_thought_level;
            managed.preferred_mode_id = preferred_mode_id;
            let mut map = self.inner.sessions.lock().await;
            map.insert(session_id, managed);
        }

        self.emit_ack(corr_id, Some("session_created".to_string()), Some(header));
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    async fn handle_session_hydrate(&self, corr_id: String, req: SessionHydrateRequest) {
        let now = now_rfc3339();
        let title = if !req.title.trim().is_empty() {
            req.title.clone()
        } else {
            req.custom_title
                .clone()
                .unwrap_or_else(|| "Session".to_string())
        };
        let mut state = SessionState::new(
            req.session_id.clone(),
            Some(self.inner.config.node_id.clone()),
            req.project_id,
            req.workspace_path,
            req.agent_id.clone(),
            title,
            req.created_at.as_deref().unwrap_or(&now),
        );
        state.header.custom_title = req.custom_title;
        state.header.pinned = req.pinned;
        state.header.is_cold_restored = true;
        state.header.parent_session_id = req.parent_session_id;
        if !req.participating_agent_ids.is_empty() {
            state.header.participating_agent_ids = req.participating_agent_ids;
        }
        if let Some(updated) = req.updated_at {
            state.header.updated_at = Some(updated);
        }
        state.entries = req.entries;
        state.plan = req.plan;
        state.config_options = req.config_options;
        state.refresh_header_config_fields();
        state.available_commands = req.available_commands;
        state.seq = req.initial_seq;
        state.sync_entry_counter_from_hydrated();

        let mut managed = ManagedSession::new(
            state,
            self.inner.config.coalesce_window_ms,
            req.mcp_servers,
            req.system_prompt,
            req.env_overrides,
            req.bypass_permissions,
        );
        managed.provider_affinities = req.provider_affinities;
        managed.hydrated_fallback_summary = req.handoff_summary;
        managed.queued_prompts = req
            .queued_prompts
            .into_iter()
            .map(QueuedPrompt::from_record)
            .collect();
        managed.state.header.queued_prompt_count = managed.queued_prompts.len() as u32;
        let header = managed.state.header.clone();

        {
            let mut map = self.inner.sessions.lock().await;
            if let Some(mut old) = map.remove(&req.session_id) {
                if let Some(mut live) = old.live.take() {
                    live.client.close().await;
                    if let Some(mut child) = live.child.take() {
                        child.kill_tree().await;
                    }
                }
            }
            map.insert(req.session_id, managed);
        }

        self.emit_ack(corr_id, Some("session_hydrated".to_string()), Some(header));
    }

    async fn handle_session_update(&self, corr_id: String, req: SessionUpdateRequest) {
        let mut disconnect_live: Option<LiveAgentHandle> = None;
        let header = {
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
            if let Some(title) = req.title {
                let trimmed = title.trim().to_string();
                if !trimmed.is_empty() {
                    sess.state.header.custom_title = Some(trimmed.clone());
                    sess.state.header.title = trimmed.clone();
                    ops.push(TranscriptDeltaOp::TitleUpdate { title: trimmed });
                }
            }
            if let Some(pinned) = req.pinned {
                sess.state.header.pinned = pinned;
            }
            if let Some(ws) = req.workspace_path {
                if sess.state.header.workspace_path != ws {
                    sess.state.header.workspace_path = ws.clone();
                    sess.state.header.has_workspace = !ws.trim().is_empty();
                    disconnect_live = sess.live.take();
                    sess.state.header.is_connected = false;
                }
            }
            if let Some(mcp) = req.mcp_servers {
                if sess.mcp_servers != mcp {
                    sess.mcp_servers = mcp;
                    if disconnect_live.is_none() {
                        disconnect_live = sess.live.take();
                        sess.state.header.is_connected = false;
                    }
                }
            }
            if let Some(sp) = req.system_prompt {
                if sess.system_prompt.as_ref() != Some(&sp) {
                    sess.system_prompt = if sp.is_null() { None } else { Some(sp) };
                    if disconnect_live.is_none() {
                        disconnect_live = sess.live.take();
                        sess.state.header.is_connected = false;
                    }
                }
            }
            if let Some(env_ov) = req.env_overrides {
                if sess.env_overrides != env_ov {
                    sess.env_overrides = env_ov;
                    if disconnect_live.is_none() {
                        disconnect_live = sess.live.take();
                        sess.state.header.is_connected = false;
                    }
                }
            }
            if let Some(bypass) = req.bypass_permissions {
                sess.bypass_permissions = bypass;
            }
            sess.state.header.updated_at = Some(now_rfc3339());
            self.push_ops_and_maybe_flush(sess, ops);
            sess.state.header.clone()
        };

        if let Some(mut live) = disconnect_live {
            live.client.close().await;
            if let Some(mut child) = live.child.take() {
                child.kill_tree().await;
            }
        }

        self.emit_ack(corr_id, Some("session_updated".to_string()), Some(header));
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    async fn handle_session_delete(&self, corr_id: String, req: SessionIdRequest) {
        self.cancel_pending_approvals_for_session(&req.session_id)
            .await;
        let removed = { self.inner.sessions.lock().await.remove(&req.session_id) };
        if let Some(mut sess) = removed {
            if let Some(mut live) = sess.live.take() {
                live.client.close().await;
                if let Some(mut child) = live.child.take() {
                    child.kill_tree().await;
                }
            }
        }
        self.emit_ack(corr_id, Some("session_deleted".to_string()), None);
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    async fn handle_session_disconnect(&self, corr_id: String, req: SessionDisconnectRequest) {
        self.cancel_pending_approvals_for_session(&req.session_id)
            .await;
        let live_opt = {
            let mut map = self.inner.sessions.lock().await;
            if req.evict {
                map.remove(&req.session_id).and_then(|mut s| s.live.take())
            } else if let Some(sess) = map.get_mut(&req.session_id) {
                sess.state.header.is_connected = false;
                sess.state.acp_session_id = None;
                sess.coalescer.clear();
                sess.delta_ring.clear();
                sess.live.take()
            } else {
                None
            }
        };
        if let Some(mut live) = live_opt {
            live.client.close().await;
            if let Some(mut child) = live.child.take() {
                child.kill_tree().await;
            }
        }
        self.emit_ack(corr_id, Some("session_disconnected".to_string()), None);
    }

    async fn handle_session_fork(&self, corr_id: String, req: SessionForkRequest) {
        let (ws, proj, default_agent, source_summary, inherited_mcp, inherited_sp, inherited_env) = {
            let map = self.inner.sessions.lock().await;
            match map.get(&req.source_session_id) {
                Some(src) => (
                    src.state.header.workspace_path.clone(),
                    src.state.header.project_id.clone(),
                    src.state.header.agent_id.clone(),
                    build_handoff_summary(&src.state.entries, false),
                    src.mcp_servers.clone(),
                    src.system_prompt.clone(),
                    src.env_overrides.clone(),
                ),
                None => {
                    self.emit_error(
                        corr_id,
                        "session_not_found",
                        format!("source session \"{}\" not found", req.source_session_id),
                    );
                    return;
                }
            }
        };

        let new_id = req
            .session_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("sess_{}", Uuid::new_v4().simple()));
        let agent_id = req
            .agent_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(default_agent);
        let title = req
            .title
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "Forked Session".to_string());
        let now = now_rfc3339();
        let mut state = SessionState::new(
            new_id.clone(),
            Some(self.inner.config.node_id.clone()),
            req.project_id.or(proj),
            req.workspace_path.unwrap_or(ws),
            agent_id,
            title,
            &now,
        );
        state.header.parent_session_id = Some(req.source_session_id);
        let header = state.header.clone();

        let mut managed = ManagedSession::new(
            state,
            self.inner.config.coalesce_window_ms,
            if req.mcp_servers.is_empty() {
                inherited_mcp
            } else {
                req.mcp_servers
            },
            req.system_prompt.or(inherited_sp),
            if req.env_overrides.is_empty() {
                inherited_env
            } else {
                req.env_overrides
            },
            false,
        );
        managed.pending_handoff_context = req.handoff_summary.or(source_summary);

        self.inner.sessions.lock().await.insert(new_id, managed);
        self.emit_ack(corr_id, Some("session_forked".to_string()), Some(header));
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    async fn handle_session_switch_provider(
        &self,
        corr_id: String,
        req: SessionSwitchProviderRequest,
    ) {
        let (header, old_live, snapshot_to_emit) = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let from_agent_id = sess.state.header.agent_id.clone();
            if from_agent_id == req.target_agent_id {
                let h = sess.state.header.clone();
                drop(map);
                self.emit_ack(corr_id, Some("provider_unchanged".to_string()), Some(h));
                return;
            }
            let old_live = sess.live.take();
            sess.state.header.is_connected = false;
            let target_affinity = sess.provider_affinities.get(&req.target_agent_id).cloned();
            sess.state.acp_session_id = target_affinity.as_ref().map(|a| a.acp_session_id.clone());
            sess.state.header.is_cold_restored = target_affinity.is_some();
            sess.state.header.agent_id = req.target_agent_id.clone();
            if let Some(mcp) = req.mcp_servers {
                sess.mcp_servers = mcp;
            }
            if let Some(sp) = req.system_prompt {
                sess.system_prompt = if sp.is_null() { None } else { Some(sp) };
            }
            if let Some(env_ov) = req.env_overrides {
                sess.env_overrides = env_ov;
            }

            let now = now_rfc3339();
            let pending_origin = match sess.state.entries.last() {
                Some(TranscriptEntry::ProviderHandoff {
                    id, from_agent_id, ..
                }) => Some((id.clone(), from_agent_id.clone())),
                _ => None,
            };

            let mut snapshot_to_emit = None;
            if let Some((pending_id, orig_from)) = pending_origin {
                if orig_from == req.target_agent_id {
                    // Reverting back to origin provider before any turn was sent: drop pending banner.
                    sess.state.entries.pop();
                    let mut participants: Vec<String> = Vec::new();
                    for entry in &sess.state.entries {
                        let aid = match entry {
                            TranscriptEntry::AssistantMessage { agent_id, .. }
                            | TranscriptEntry::Thought { agent_id, .. }
                            | TranscriptEntry::ToolCall { agent_id, .. } => agent_id.as_deref(),
                            TranscriptEntry::ProviderHandoff { to_agent_id, .. } => {
                                Some(to_agent_id.as_str())
                            }
                            _ => None,
                        };
                        if let Some(id) = aid {
                            if !participants.iter().any(|p| p == id) {
                                participants.push(id.to_string());
                            }
                        }
                    }
                    if !participants.iter().any(|p| p == &req.target_agent_id) {
                        participants.push(req.target_agent_id.clone());
                    }
                    sess.state.header.participating_agent_ids = participants;
                    sess.state.header.entry_count = sess.state.entries.len() as u64;
                    sess.state.seq = sess.state.seq.saturating_add(1);
                    let snap = build_session_snapshot(sess, Vec::new());
                    snapshot_to_emit = Some(snap);
                } else {
                    // Switching A -> B -> C before sending a turn: update pending handoff in place.
                    if !sess
                        .state
                        .header
                        .participating_agent_ids
                        .contains(&req.target_agent_id)
                    {
                        sess.state
                            .header
                            .participating_agent_ids
                            .push(req.target_agent_id.clone());
                    }
                    let updated_entry = TranscriptEntry::ProviderHandoff {
                        id: pending_id,
                        timestamp: now.clone(),
                        from_agent_id: orig_from,
                        to_agent_id: req.target_agent_id.clone(),
                        to_agent_name: req
                            .target_agent_name
                            .unwrap_or_else(|| req.target_agent_id.clone()),
                        to_model_label: req.target_model_label,
                        summary_note: req.summary_note,
                    };
                    let mut ops = sess.state.append_or_upsert_entry(updated_entry, true, &now);
                    ops.push(sess.affinities_replace_op());
                    self.push_ops_and_maybe_flush(sess, ops);
                }
            } else {
                if !sess
                    .state
                    .header
                    .participating_agent_ids
                    .contains(&req.target_agent_id)
                {
                    sess.state
                        .header
                        .participating_agent_ids
                        .push(req.target_agent_id.clone());
                }
                let entry_id = sess.state.next_entry_id("handoff");
                let handoff_entry = TranscriptEntry::ProviderHandoff {
                    id: entry_id,
                    timestamp: now.clone(),
                    from_agent_id,
                    to_agent_id: req.target_agent_id.clone(),
                    to_agent_name: req
                        .target_agent_name
                        .unwrap_or_else(|| req.target_agent_id.clone()),
                    to_model_label: req.target_model_label,
                    summary_note: req.summary_note,
                };
                let mut ops = sess
                    .state
                    .append_or_upsert_entry(handoff_entry, false, &now);
                ops.push(sess.affinities_replace_op());
                self.push_ops_and_maybe_flush(sess, ops);
            }
            (sess.state.header.clone(), old_live, snapshot_to_emit)
        };

        if let Some(snap) = snapshot_to_emit {
            let mut env = Envelope::new(
                new_msg_id(),
                "session.snapshot",
                now_rfc3339(),
                serde_json::to_value(snap).unwrap_or_else(|_| json!({})),
            );
            env.node_id = Some(self.inner.config.node_id.clone());
            self.emit(env);
        }

        if let Some(mut live) = old_live {
            live.client.close().await;
            if let Some(mut child) = live.child.take() {
                child.kill_tree().await;
            }
        }

        self.emit_ack(corr_id, Some("provider_switched".to_string()), Some(header));
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    async fn handle_session_goal_control(&self, corr_id: String, req: SessionGoalControlRequest) {
        let (client_opt, acp_sid_opt) = {
            let map = self.inner.sessions.lock().await;
            let Some(sess) = map.get(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            (
                sess.live.as_ref().map(|l| l.client.clone()),
                sess.state.acp_session_id.clone(),
            )
        };

        if let (Some(client), Some(acp_sid)) = (client_opt, acp_sid_opt) {
            match client
                .control_goal(
                    &acp_sid,
                    &req.action,
                    req.objective.as_deref(),
                    req.token_budget,
                )
                .await
            {
                Ok(res) => {
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(&req.session_id) {
                        if let Some(snap) = res.snapshot {
                            sess.state.goal = Some(snap.clone());
                            self.push_ops_and_maybe_flush(
                                sess,
                                vec![TranscriptDeltaOp::GoalUpdate { goal: Some(snap) }],
                            );
                        } else if req.action == "clear" {
                            sess.state.goal = None;
                            self.push_ops_and_maybe_flush(
                                sess,
                                vec![TranscriptDeltaOp::GoalUpdate { goal: None }],
                            );
                        }
                    }
                    self.emit_ack(corr_id, Some("goal_updated".to_string()), None);
                }
                Err(err) => self.emit_error(corr_id, "goal_control_failed", err.to_string()),
            }
        } else {
            // Cold session: allow clearing goal locally cleanly.
            if req.action == "clear" {
                let mut map = self.inner.sessions.lock().await;
                if let Some(sess) = map.get_mut(&req.session_id) {
                    sess.state.goal = None;
                    self.push_ops_and_maybe_flush(
                        sess,
                        vec![TranscriptDeltaOp::GoalUpdate { goal: None }],
                    );
                }
                self.emit_ack(corr_id, Some("goal_cleared".to_string()), None);
            } else {
                self.emit_error(
                    corr_id,
                    "session_not_connected",
                    "session must be connected to control autonomous goals".to_string(),
                );
            }
        }
    }

    async fn handle_session_entry_append(&self, corr_id: String, req: SessionEntryAppendRequest) {
        let now = now_rfc3339();
        let entry_id = entry_id_of(&req.entry).to_string();
        let mut map = self.inner.sessions.lock().await;
        let Some(sess) = map.get_mut(&req.session_id) else {
            self.emit_error(
                corr_id,
                "session_not_found",
                format!("session \"{}\" not found", req.session_id),
            );
            return;
        };
        let ops = sess
            .state
            .append_or_upsert_entry(req.entry, req.upsert, &now);
        self.push_ops_and_maybe_flush(sess, ops);
        drop(map);

        let mut extra = BTreeMap::new();
        extra.insert("sessionId".to_string(), json!(req.session_id));
        extra.insert("entryId".to_string(), json!(entry_id));
        self.emit_ack_extra(corr_id, Some("entry_appended".to_string()), None, extra);
    }

    async fn handle_session_diffs_read(&self, corr_id: String, req: SessionDiffsReadRequest) {
        let diffs = {
            let map = self.inner.sessions.lock().await;
            let Some(sess) = map.get(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            sess.state.collect_diffs(req.path.as_deref())
        };
        let result = SessionDiffsResult {
            session_id: req.session_id,
            diffs,
        };
        let mut reply = Envelope::new(
            new_msg_id(),
            "session.diffs.result",
            now_rfc3339(),
            serde_json::to_value(result).unwrap_or_else(|_| json!({})),
        );
        reply.node_id = Some(self.inner.config.node_id.clone());
        reply.correlation_id = Some(corr_id);
        self.emit(reply);
    }

    async fn handle_session_search_in_memory(&self, corr_id: String, req: SessionSearchRequest) {
        let query_lower = req.query.trim().to_lowercase();
        let mut hits = Vec::new();
        if !query_lower.is_empty() {
            let map = self.inner.sessions.lock().await;
            'outer: for (sid, sess) in map.iter() {
                for entry in &sess.state.entries {
                    let body = entry_searchable_text(entry);
                    if let Some(pos) = body.to_lowercase().find(&query_lower) {
                        let start = body
                            .char_indices()
                            .map(|(i, _)| i)
                            .rfind(|&i| i <= pos.saturating_sub(32))
                            .unwrap_or(0);
                        let snippet = truncate_chars(&body[start..], 160);
                        hits.push(SessionSearchHit {
                            session_id: sid.clone(),
                            entry_id: entry_id_of(entry).to_string(),
                            snippet,
                        });
                        if hits.len() >= req.limit {
                            break 'outer;
                        }
                    }
                }
            }
        }
        let result = SessionSearchResult {
            query: req.query,
            hits,
        };
        let mut reply = Envelope::new(
            new_msg_id(),
            "session.search.result",
            now_rfc3339(),
            serde_json::to_value(result).unwrap_or_else(|_| json!({})),
        );
        reply.node_id = Some(self.inner.config.node_id.clone());
        reply.correlation_id = Some(corr_id);
        self.emit(reply);
    }

    async fn handle_session_subscribe(&self, corr_id: String, req: SessionSubscribeRequest) {
        enum SubReply {
            UpToDate {
                seq: u64,
                pending: Vec<ApprovalRequestedEvent>,
            },
            Replay {
                deltas: Vec<crate::hub::SessionDelta>,
                pending: Vec<ApprovalRequestedEvent>,
            },
            Snapshot(Box<SessionSnapshotEvent>),
        }

        let reply = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            sess.subscribers = sess.subscribers.saturating_add(1);

            if let Some(from_seq) = req.from_seq {
                match sess.delta_ring.replay_since(from_seq) {
                    ReplayDecision::UpToDate if from_seq == sess.state.seq => {
                        let pending = self.pending_approvals_for(&req.session_id).await;
                        SubReply::UpToDate {
                            seq: sess.state.seq,
                            pending,
                        }
                    }
                    ReplayDecision::Deltas(missed) => {
                        let pending = self.pending_approvals_for(&req.session_id).await;
                        SubReply::Replay {
                            deltas: missed,
                            pending,
                        }
                    }
                    ReplayDecision::UpToDate | ReplayDecision::NeedSnapshot => {
                        let pending = self.pending_approvals_for(&req.session_id).await;
                        SubReply::Snapshot(Box::new(build_session_snapshot(sess, pending)))
                    }
                }
            } else {
                let pending = self.pending_approvals_for(&req.session_id).await;
                SubReply::Snapshot(Box::new(build_session_snapshot(sess, pending)))
            }
        };

        match reply {
            SubReply::UpToDate { seq, pending } => {
                let mut extra = BTreeMap::new();
                extra.insert("sessionId".to_string(), json!(req.session_id));
                extra.insert("seq".to_string(), json!(seq));
                self.emit_ack_extra(corr_id, Some("up_to_date".to_string()), None, extra);
                for event in pending {
                    self.emit_approval_requested(&event);
                }
            }
            SubReply::Replay { deltas, pending } => {
                let mut extra = BTreeMap::new();
                extra.insert("sessionId".to_string(), json!(req.session_id));
                extra.insert("count".to_string(), json!(deltas.len()));
                self.emit_ack_extra(corr_id, Some("replayed".to_string()), None, extra);
                for delta in deltas {
                    self.emit_delta(delta);
                }
                for event in pending {
                    self.emit_approval_requested(&event);
                }
            }
            SubReply::Snapshot(snapshot) => {
                let mut env = Envelope::new(
                    new_msg_id(),
                    "session.snapshot",
                    now_rfc3339(),
                    serde_json::to_value(snapshot).unwrap_or_else(|_| json!({})),
                );
                env.node_id = Some(self.inner.config.node_id.clone());
                env.correlation_id = Some(corr_id);
                self.emit(env);
            }
        }
    }

    async fn pending_approvals_for(&self, session_id: &str) -> Vec<ApprovalRequestedEvent> {
        self.inner
            .approvals
            .lock()
            .await
            .values()
            .filter(|a| a.event.session_id == session_id)
            .map(|a| a.event.clone())
            .collect()
    }

    async fn handle_session_config_set(&self, corr_id: String, req: SessionConfigSetRequest) {
        // Intercept Polyglot's universal bypass-permissions virtual mode cleanly.
        if req.config_id == "mode" && req.value == BYPASS_PERMISSIONS_MODE_ID {
            let header = {
                let mut map = self.inner.sessions.lock().await;
                let Some(sess) = map.get_mut(&req.session_id) else {
                    self.emit_error(
                        corr_id,
                        "session_not_found",
                        format!("session \"{}\" not found", req.session_id),
                    );
                    return;
                };
                sess.bypass_permissions = true;
                sess.preferred_mode_id = Some(BYPASS_PERMISSIONS_MODE_ID.to_string());
                sess.state.header.current_mode_id = Some(BYPASS_PERMISSIONS_MODE_ID.to_string());
                for opt in &mut sess.state.config_options {
                    if is_mode_config_option(opt) {
                        opt.current_value = BYPASS_PERMISSIONS_MODE_ID.to_string();
                    }
                }
                let ops = vec![TranscriptDeltaOp::ConfigOptionsReplace {
                    config_options: sess.state.config_options.clone(),
                }];
                self.push_ops_and_maybe_flush(sess, ops);
                sess.state.header.clone()
            };
            self.emit_ack(corr_id, Some("config_updated".to_string()), Some(header));
            self.emit(self.build_incremental_inventory_envelope().await);
            return;
        }

        let (live_client, acp_sid) = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            if req.config_id == "mode" {
                sess.bypass_permissions = false;
            }
            (
                sess.live.as_ref().map(|l| l.client.clone()),
                sess.state.acp_session_id.clone(),
            )
        };

        if let (Some(client), Some(acp_sid)) = (live_client, acp_sid) {
            match client
                .set_config_option(&acp_sid, &req.config_id, &req.value)
                .await
            {
                Ok(res) => {
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(&req.session_id) {
                        let now = now_rfc3339();
                        let ops = sess.state.apply_update(
                            &crate::acp::ParsedSessionUpdate::ConfigOptionUpdate {
                                config_options: res.config_options,
                            },
                            &now,
                        );
                        self.push_ops_and_maybe_flush(sess, ops);
                        let header = sess.state.header.clone();
                        drop(map);
                        self.emit_ack(corr_id, Some("config_updated".to_string()), Some(header));
                        self.emit(self.build_incremental_inventory_envelope().await);
                        return;
                    }
                }
                Err(err) if err.is_method_not_found() => {
                    let legacy = if req.config_id == "model" {
                        client.set_model(&acp_sid, &req.value).await
                    } else if req.config_id == "mode" {
                        client.set_mode(&acp_sid, &req.value).await
                    } else {
                        Err(err)
                    };
                    if let Err(lerr) = legacy {
                        self.emit_error(corr_id, "config_update_failed", lerr.to_string());
                        return;
                    }
                }
                Err(err) => {
                    self.emit_error(corr_id, "config_update_failed", err.to_string());
                    return;
                }
            }
        }

        // Update local config choice cleanly (cold session or legacy set_model/set_mode).
        let mut map = self.inner.sessions.lock().await;
        if let Some(sess) = map.get_mut(&req.session_id) {
            let mut matched_slot = None;
            for opt in &mut sess.state.config_options {
                if opt.id == req.config_id {
                    opt.current_value = req.value.clone();
                    if is_model_config_option(opt) {
                        matched_slot = Some("model");
                    } else if is_thought_config_option(opt) {
                        matched_slot = Some("thought");
                    } else if is_mode_config_option(opt) {
                        matched_slot = Some("mode");
                    }
                }
            }
            let lower_id = req.config_id.to_ascii_lowercase();
            if matched_slot == Some("model") || lower_id == "model" {
                sess.preferred_model_id = Some(req.value.clone());
                sess.state.header.current_model_id = Some(req.value.clone());
            } else if matched_slot == Some("thought")
                || lower_id == "thought_level"
                || lower_id == "reasoning_effort"
                || lower_id == "thinking_level"
            {
                sess.preferred_thought_level = Some(req.value.clone());
            } else if matched_slot == Some("mode") || lower_id == "mode" {
                sess.preferred_mode_id = Some(req.value.clone());
                sess.state.header.current_mode_id = Some(req.value.clone());
            }
            sess.state.refresh_header_config_fields();
            let ops = vec![TranscriptDeltaOp::ConfigOptionsReplace {
                config_options: sess.state.config_options.clone(),
            }];
            self.push_ops_and_maybe_flush(sess, ops);
            let header = sess.state.header.clone();
            drop(map);
            self.emit_ack(corr_id, Some("config_updated".to_string()), Some(header));
            self.emit(self.build_incremental_inventory_envelope().await);
        }
    }

    async fn handle_prompt_send(&self, corr_id: String, req: PromptSendRequest) {
        let cmid = req.client_message_id.clone();
        let mut disconnect_live: Option<LiveAgentHandle> = None;

        let is_running = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            if let Some(id) = cmid.as_deref() {
                if !sess.idempotency.check_and_record(id) {
                    drop(map);
                    let mut extra = BTreeMap::new();
                    extra.insert("clientMessageId".to_string(), json!(id));
                    self.emit_ack_extra(
                        corr_id,
                        Some("duplicate_ignored".to_string()),
                        None,
                        extra,
                    );
                    return;
                }
            }
            // Apply optional per-turn runtime overrides cleanly.
            if let Some(mcp) = req.mcp_servers {
                if sess.mcp_servers != mcp {
                    sess.mcp_servers = mcp;
                    if !matches!(
                        sess.state.header.status,
                        SessionStatus::Running
                            | SessionStatus::Connecting
                            | SessionStatus::NeedsPermission
                    ) {
                        disconnect_live = sess.live.take();
                        sess.state.header.is_connected = false;
                    }
                }
            }
            if let Some(sp) = req.system_prompt {
                let normalized = if sp.is_null() { None } else { Some(sp) };
                if sess.system_prompt != normalized {
                    sess.system_prompt = normalized;
                }
            }
            if let Some(env_ov) = req.env_overrides {
                if sess.env_overrides != env_ov {
                    sess.env_overrides = env_ov;
                }
            }
            if let Some(bypass) = req.bypass_permissions {
                sess.bypass_permissions = bypass;
            }
            matches!(
                sess.state.header.status,
                SessionStatus::Running | SessionStatus::Connecting | SessionStatus::NeedsPermission
            )
        };

        if let Some(mut live) = disconnect_live {
            live.client.close().await;
            if let Some(mut child) = live.child.take() {
                child.kill_tree().await;
            }
        }

        let blocks = if req.blocks.is_empty() && !req.attachments.is_empty() {
            build_blocks_from_attachments(&req.prompt, &req.attachments)
        } else {
            req.blocks
        };
        let attachment_summaries = req
            .attachments
            .into_iter()
            .map(PromptAttachmentInput::into_summary)
            .collect();

        let item = QueuedPrompt {
            id: format!("q_{}", Uuid::new_v4().simple()),
            prompt: req.prompt,
            blocks,
            attachments: attachment_summaries,
            invoked_skill_label: req.invoked_skill_label,
            compat_notice: req.compat_notice,
            workflow_mode_name: req.workflow_mode_name,
            sender_device_name: req.sender_device_name,
            source_session_id: req.source_session_id,
            source_session_title: req.source_session_title,
            delegation_depth: req.delegation_depth,
            delegation_chain: req.delegation_chain,
            created_at: now_rfc3339(),
        };

        if is_running {
            match req.dispatch_mode {
                PromptDispatchMode::Steer => {
                    let (client_opt, acp_sid_opt, agent_id) = {
                        let map = self.inner.sessions.lock().await;
                        let sess = map.get(&req.session_id).unwrap();
                        (
                            sess.live.as_ref().map(|l| l.client.clone()),
                            sess.state.acp_session_id.clone(),
                            sess.state.header.agent_id.clone(),
                        )
                    };
                    let steer_method = self
                        .find_manifest(&agent_id)
                        .await
                        .map(|m| m.extensions.default_steer_method.clone())
                        .unwrap_or_else(|| "session/steer".to_string());

                    if let (Some(client), Some(acp_sid)) = (client_opt, acp_sid_opt) {
                        let blocks = if item.blocks.is_empty() {
                            vec![ContentBlock::Text {
                                text: item.prompt.clone(),
                            }]
                        } else {
                            item.blocks.clone()
                        };
                        match client.steer_prompt(&acp_sid, blocks, &steer_method).await {
                            Ok(true) => {
                                let mut map = self.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&req.session_id) {
                                    let ops = sess.state.apply_user_prompt_rich(
                                        item.prompt,
                                        &now_rfc3339(),
                                        true,
                                        item.attachments,
                                        item.invoked_skill_label,
                                        item.compat_notice,
                                        item.source_session_id,
                                        item.source_session_title,
                                        item.delegation_depth,
                                        item.sender_device_name,
                                    );
                                    self.push_ops_and_maybe_flush(sess, ops);
                                }
                                let mut extra = BTreeMap::new();
                                if let Some(id) = cmid {
                                    extra.insert("clientMessageId".to_string(), json!(id));
                                }
                                self.emit_ack_extra(
                                    corr_id,
                                    Some("steered".to_string()),
                                    None,
                                    extra,
                                );
                                return;
                            }
                            Ok(false) => {
                                let _ = client.cancel(&acp_sid).await;
                                let mut map = self.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&req.session_id) {
                                    sess.queued_prompts.push_front(item);
                                    sess.state.header.queued_prompt_count =
                                        sess.queued_prompts.len() as u32;
                                    let qop = sess.queue_replace_op();
                                    self.push_ops_and_maybe_flush(sess, vec![qop]);
                                }
                                let mut extra = BTreeMap::new();
                                if let Some(id) = cmid {
                                    extra.insert("clientMessageId".to_string(), json!(id));
                                }
                                self.emit_ack_extra(
                                    corr_id,
                                    Some("steer_fallback_queued".to_string()),
                                    None,
                                    extra,
                                );
                                return;
                            }
                            Err(err) => {
                                self.emit_error(corr_id, "steer_failed", err.to_string());
                                return;
                            }
                        }
                    }
                }
                PromptDispatchMode::Enqueue | PromptDispatchMode::Normal => {
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(&req.session_id) {
                        sess.queued_prompts.push_back(item);
                        sess.state.header.queued_prompt_count = sess.queued_prompts.len() as u32;
                        let qop = sess.queue_replace_op();
                        self.push_ops_and_maybe_flush(sess, vec![qop]);
                    }
                    let mut extra = BTreeMap::new();
                    if let Some(id) = cmid {
                        extra.insert("clientMessageId".to_string(), json!(id));
                    }
                    self.emit_ack_extra(corr_id, Some("queued".to_string()), None, extra);
                    return;
                }
            }
        }

        let mut extra = BTreeMap::new();
        if let Some(id) = cmid {
            extra.insert("clientMessageId".to_string(), json!(id));
        }
        self.emit_ack_extra(corr_id, Some("accepted".to_string()), None, extra);
        let engine = self.clone();
        let session_id = req.session_id;
        tokio::spawn(async move {
            engine.run_prompt_turn(session_id, item).await;
        });
    }

    async fn handle_prompt_cancel(&self, corr_id: String, req: PromptCancelRequest) {
        self.cancel_pending_approvals_for_session(&req.session_id)
            .await;
        let (client_opt, acp_sid_opt) = {
            let mut map = self.inner.sessions.lock().await;
            match map.get_mut(&req.session_id) {
                Some(sess) => {
                    if !sess.queued_prompts.is_empty() {
                        sess.is_queue_paused = true;
                        sess.queue_pause_reason = Some("cancelled".to_string());
                        let qop = sess.queue_replace_op();
                        self.push_ops_and_maybe_flush(sess, vec![qop]);
                    }
                    (
                        sess.live.as_ref().map(|l| l.client.clone()),
                        sess.state.acp_session_id.clone(),
                    )
                }
                None => (None, None),
            }
        };
        if let (Some(client), Some(acp_sid)) = (client_opt, acp_sid_opt) {
            let _ = client.cancel(&acp_sid).await;
        }
        self.emit_ack(corr_id, Some("cancel_sent".to_string()), None);
    }

    async fn handle_prompt_queue_control(&self, corr_id: String, req: PromptQueueControlRequest) {
        let mut drain_now: Option<QueuedPrompt> = None;
        {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            match req.action.as_str() {
                "update" => {
                    if let Some(target_id) = req.item_id.as_deref() {
                        if let Some(item) =
                            sess.queued_prompts.iter_mut().find(|q| q.id == target_id)
                        {
                            if let Some(b) = req.blocks {
                                item.blocks = b;
                            } else if let Some(t) = req.text.as_ref() {
                                if item
                                    .blocks
                                    .iter()
                                    .all(|blk| matches!(blk, ContentBlock::Text { .. }))
                                {
                                    item.blocks = vec![ContentBlock::Text { text: t.clone() }];
                                } else if let Some(ContentBlock::Text { text }) = item
                                    .blocks
                                    .iter_mut()
                                    .find(|blk| matches!(blk, ContentBlock::Text { .. }))
                                {
                                    *text = t.clone();
                                }
                            }
                            if let Some(t) = req.text {
                                item.prompt = t;
                            }
                            if req.workflow_mode_name.is_some() {
                                item.workflow_mode_name = req.workflow_mode_name;
                            }
                        }
                    }
                }
                "remove" => {
                    if let Some(target_id) = req.item_id.as_deref() {
                        sess.queued_prompts.retain(|q| q.id != target_id);
                    }
                    if sess.queued_prompts.is_empty() {
                        sess.is_queue_paused = false;
                        sess.queue_pause_reason = None;
                    }
                }
                "reorder" => {
                    if let (Some(old_i), Some(new_i)) = (req.old_index, req.new_index) {
                        let len = sess.queued_prompts.len();
                        if old_i < len && new_i < len && old_i != new_i {
                            if let Some(moved) = sess.queued_prompts.remove(old_i) {
                                sess.queued_prompts.insert(new_i, moved);
                            }
                        }
                    }
                }
                "clear" => {
                    sess.queued_prompts.clear();
                    sess.is_queue_paused = false;
                    sess.queue_pause_reason = None;
                }
                "pause" => {
                    if !sess.queued_prompts.is_empty() {
                        sess.is_queue_paused = true;
                        sess.queue_pause_reason =
                            req.pause_reason.or_else(|| Some("manual".to_string()));
                    }
                }
                "resume" => {
                    sess.is_queue_paused = false;
                    sess.queue_pause_reason = None;
                    let idle = !matches!(
                        sess.state.header.status,
                        SessionStatus::Running
                            | SessionStatus::Connecting
                            | SessionStatus::NeedsPermission
                    );
                    if idle {
                        drain_now = sess.queued_prompts.pop_front();
                    }
                }
                "promote" => {
                    if let Some(target_id) = req.item_id.as_deref() {
                        if let Some(idx) =
                            sess.queued_prompts.iter().position(|q| q.id == target_id)
                        {
                            if let Some(item) = sess.queued_prompts.remove(idx) {
                                let idle = !matches!(
                                    sess.state.header.status,
                                    SessionStatus::Running
                                        | SessionStatus::Connecting
                                        | SessionStatus::NeedsPermission
                                );
                                if idle {
                                    drain_now = Some(item);
                                } else {
                                    sess.queued_prompts.push_front(item);
                                }
                            }
                        }
                    }
                }
                other => {
                    self.emit_error(
                        corr_id,
                        "invalid_queue_action",
                        format!("unknown prompt.queue.control action \"{other}\""),
                    );
                    return;
                }
            }
            sess.state.header.queued_prompt_count = sess.queued_prompts.len() as u32;
            let qop = sess.queue_replace_op();
            self.push_ops_and_maybe_flush(sess, vec![qop]);
        }

        self.emit_ack(corr_id, Some("queue_updated".to_string()), None);
        if let Some(item) = drain_now {
            let engine = self.clone();
            let sid = req.session_id;
            tokio::spawn(async move {
                engine.run_prompt_turn(sid, item).await;
            });
        }
    }

    async fn handle_approval_decide(&self, corr_id: String, req: ApprovalDecideRequest) {
        let pending = { self.inner.approvals.lock().await.remove(&req.approval_id) };
        let Some(entry) = pending else {
            self.emit_error(
                corr_id,
                "approval_already_resolved",
                format!(
                    "approval \"{}\" is unknown or already resolved",
                    req.approval_id
                ),
            );
            return;
        };

        let wire_result = match (&entry.kind, &req.outcome) {
            (
                ApprovalResponderKind::Permission,
                ApprovalOutcome::PermissionSelected { option_id },
            ) => {
                json!({ "outcome": { "outcome": "selected", "optionId": option_id } })
            }
            (ApprovalResponderKind::Permission, _) => {
                json!({ "outcome": { "outcome": "cancelled" } })
            }
            (
                ApprovalResponderKind::Elicitation,
                ApprovalOutcome::ElicitationAccept { content },
            ) => {
                let mut obj = json!({ "action": "accept" });
                if let Some(c) = content {
                    obj["content"] = serde_json::to_value(c).unwrap_or_else(|_| json!({}));
                }
                obj
            }
            (ApprovalResponderKind::Elicitation, ApprovalOutcome::ElicitationDecline) => {
                json!({ "action": "decline" })
            }
            (ApprovalResponderKind::Elicitation, _) => {
                json!({ "action": "cancel" })
            }
            (
                ApprovalResponderKind::GrokAskUser { question_keys },
                ApprovalOutcome::ElicitationAccept { content },
            ) => {
                let resp = ElicitationResponse {
                    action: "accept".to_string(),
                    content: content.clone(),
                    meta: None,
                };
                serde_json::to_value(encode_grok_ask_user_response(&resp, question_keys))
                    .unwrap_or_else(|_| json!({ "outcome": "cancelled" }))
            }
            (ApprovalResponderKind::GrokAskUser { .. }, _) => {
                json!({ "outcome": "cancelled" })
            }
        };

        if let Err(err) = entry.responder.reply_result(wire_result).await {
            self.emit_error(corr_id, "approval_reply_failed", err.to_string());
            return;
        }

        // Restore session running status.
        {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(&entry.event.session_id) {
                sess.state.header.has_pending_permission = false;
                sess.state.header.has_pending_question = false;
                if sess.state.header.status == SessionStatus::NeedsPermission {
                    sess.state.header.status = SessionStatus::Running;
                    sess.state.header.activity_state = AgentActivityState::Working;
                    self.push_ops_and_maybe_flush(
                        sess,
                        vec![TranscriptDeltaOp::StatusUpdate {
                            status: SessionStatus::Running,
                            activity_state: AgentActivityState::Working,
                            detail: None,
                            last_stop_reason: None,
                        }],
                    );
                }
            }
        }

        let resolved = ApprovalResolvedEvent {
            approval_id: entry.event.approval_id,
            node_id: Some(self.inner.config.node_id.clone()),
            session_id: entry.event.session_id,
            winner_device_id: req.decided_by_device_id,
            resolved_at: now_rfc3339(),
            outcome: req.outcome,
            already_resolved: false,
        };
        let mut env = Envelope::new(
            new_msg_id(),
            "approval.resolved",
            now_rfc3339(),
            serde_json::to_value(resolved).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        env.correlation_id = Some(corr_id);
        self.emit(env);
    }

    async fn handle_provider_upsert(&self, corr_id: String, req: ProviderUpsertRequest) {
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

    async fn handle_provider_remove(&self, corr_id: String, req: ProviderRemoveRequest) {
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

    async fn handle_provider_probe(&self, corr_id: String, req: ProviderProbeRequest) {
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
        let mut events = connected.events;
        let pump = tokio::spawn(async move {
            while let Some(ev) = events.recv().await {
                if let PeerEvent::Notification { method, params } = ev {
                    if method == "session/update" {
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
        let timeout = Duration::from_secs(manifest.launch.connect_timeout_secs.max(10));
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
        );
        let mut extra = BTreeMap::new();
        let mut probed_caps: Option<ProbedCaps> = None;
        let outcome: Result<()> = match init_res {
            Ok(Ok(init)) => {
                extra.insert("providerId".to_string(), json!(manifest.id));
                extra.insert("protocolVersion".to_string(), json!(init.protocol_version));
                extra.insert("agentInfo".to_string(), json!(init.agent_info));
                extra.insert(
                    "agentCapabilities".to_string(),
                    json!(init.agent_capabilities),
                );
                extra.insert("authMethods".to_string(), json!(init.auth_methods));

                if req.include_session_probe {
                    if let Ok(Ok(sess)) =
                        tokio::time::timeout(timeout, client.new_session(&cwd, Vec::new(), None))
                            .await
                    {
                        extra.insert("configOptions".to_string(), json!(sess.config_options));
                        let tier_name = sess.tier_name();
                        extra.insert("tierName".to_string(), json!(tier_name));

                        let mut by_model_typed: Option<BTreeMap<String, Vec<ConfigOption>>> = None;
                        if req.include_model_config_probe {
                            if let Some(model_opt) = sess.config_options.iter().find(|opt| {
                                opt.category.as_deref() == Some("model")
                                    || opt.id.eq_ignore_ascii_case("model")
                            }) {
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
                                        Duration::from_secs(5),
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

                        tokio::time::sleep(Duration::from_millis(80)).await;
                        let cmds = collected_commands.lock().await.clone();
                        extra.insert("commands".to_string(), json!(cmds));
                        probed_caps = Some((sess.config_options, by_model_typed, tier_name, cmds));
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

        if let Some((cfg_opts, by_model, tier_name, cmds)) = probed_caps {
            if self
                .cache_agent_capabilities(&manifest.id, &cfg_opts, by_model, tier_name, Some(cmds))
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

    async fn handle_provider_auth(&self, corr_id: String, req: ProviderAuthRequest) {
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
        self.spawn_peer_event_pump(auth_sid.clone(), connected.events);

        let stderr_pump = connected.stderr.map(|mut rx| {
            let engine = self.clone();
            let provider_id = manifest.id.clone();
            tokio::spawn(async move {
                while let Some(line) = rx.recv().await {
                    let mut env = Envelope::new(
                        new_msg_id(),
                        "provider.auth.stderr",
                        now_rfc3339(),
                        json!({ "providerId": provider_id, "line": line }),
                    );
                    env.node_id = Some(engine.inner.config.node_id.clone());
                    engine.emit(env);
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
        let timeout = Duration::from_secs(manifest.launch.connect_timeout_secs.max(15));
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
                    let _ = tokio::time::timeout(Duration::from_secs(15), client.logout()).await;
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

    async fn handle_provider_logout(&self, corr_id: String, req: ProviderLogoutRequest) {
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

        let timeout = Duration::from_secs(manifest.launch.connect_timeout_secs.max(10));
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

    async fn handle_provider_query(&self, corr_id: String, req: ProviderQueryRequest) {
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
                    if method != "session/update" {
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

        let client_meta = if manifest.capabilities.client_initialize_meta.is_null() {
            None
        } else {
            Some(manifest.capabilities.client_initialize_meta.clone())
        };
        let timeout = Duration::from_secs(manifest.launch.connect_timeout_secs.max(15));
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
                        Duration::from_secs(15),
                        client.send_extension_request(method, json!({})),
                    )
                    .await
                    .map_err(|_| AcpdError::Timeout(format!("{method} timed out")))??;
                    ext_results.insert(method.clone(), val);
                }
                for method in &req.optional_extension_methods {
                    if let Ok(Ok(val)) = tokio::time::timeout(
                        Duration::from_secs(6),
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
                    Duration::from_secs(25),
                    client.new_session(&cwd, Vec::new(), None),
                )
                .await
                .map_err(|_| AcpdError::Timeout("session/new timed out".to_string()))??;
                let _ = tokio::time::timeout(
                    Duration::from_secs(25),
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
        if want_prompt {
            let _ = tokio::time::timeout(Duration::from_millis(150), collector).await;
            let text = collected_text.lock().await.clone();
            extra.insert("text".to_string(), json!(text));
        } else {
            collector.abort();
        }

        match res {
            Ok(()) => self.emit_ack_extra(corr_id, Some("queried".to_string()), None, extra),
            Err(err) => {
                let code = if err.is_auth_required() {
                    "auth_required"
                } else {
                    "provider_query_failed"
                };
                self.emit_error(corr_id, code, err.to_string());
            }
        }
    }

    async fn handle_send_to_session(&self, corr_id: String, req: SendToSessionRequest) {
        if req.delegation_chain.len() >= MAX_DELEGATION_DEPTH {
            self.emit_error(
                corr_id,
                "max_depth_exceeded",
                format!("maximum delegation depth ({MAX_DELEGATION_DEPTH}) exceeded"),
            );
            return;
        }
        if let Some(target_sid) = &req.session_id {
            if req.delegation_chain.iter().any(|id| id == target_sid) {
                self.emit_error(
                    corr_id,
                    "cycle_detected",
                    format!("cross-session cycle detected for \"{target_sid}\""),
                );
                return;
            }
        }

        let target_session_id = if let Some(sid) = req.session_id.filter(|s| !s.trim().is_empty()) {
            sid
        } else {
            let sid = format!("sess_{}", Uuid::new_v4().simple());
            let default_agent = {
                let manifests = self.inner.manifests.lock().await;
                manifests
                    .first()
                    .map(|m| m.id.clone())
                    .unwrap_or_else(|| "agy".to_string())
            };
            let agent_id = req.agent_id.unwrap_or(default_agent);
            let state = SessionState::new(
                sid.clone(),
                Some(self.inner.config.node_id.clone()),
                req.project_id,
                req.workspace_path.unwrap_or_default(),
                agent_id,
                req.title.unwrap_or_else(|| "Delegated Session".to_string()),
                &now_rfc3339(),
            );
            self.inner.sessions.lock().await.insert(
                sid.clone(),
                ManagedSession::new(
                    state,
                    self.inner.config.coalesce_window_ms,
                    Vec::new(),
                    None,
                    BTreeMap::new(),
                    false,
                ),
            );
            sid
        };

        let depth = (req.delegation_chain.len() as u32) + 1;
        let caller_node = req.caller_node_id.clone();
        let wait_for_turn = req.wait_for_turn;
        let engine = self.clone();
        let sid_clone = target_session_id.clone();
        let item = QueuedPrompt {
            id: format!("q_{}", Uuid::new_v4().simple()),
            prompt: req.prompt,
            blocks: Vec::new(),
            attachments: Vec::new(),
            invoked_skill_label: None,
            compat_notice: None,
            workflow_mode_name: None,
            sender_device_name: None,
            source_session_id: req.caller_session_id,
            source_session_title: None,
            delegation_depth: Some(depth),
            delegation_chain: req.delegation_chain,
            created_at: now_rfc3339(),
        };

        if wait_for_turn {
            tokio::spawn(async move {
                engine.run_prompt_turn(sid_clone.clone(), item).await;
                let last_text = {
                    let map = engine.inner.sessions.lock().await;
                    map.get(&sid_clone).and_then(|s| {
                        s.state.entries.iter().rev().find_map(|e| match e {
                            TranscriptEntry::AssistantMessage { text, .. } => Some(text.clone()),
                            _ => None,
                        })
                    })
                };
                let mut res_env = Envelope::new(
                    new_msg_id(),
                    "orchestration.send_to_session.result",
                    now_rfc3339(),
                    json!({
                        "ok": true,
                        "sessionId": sid_clone,
                        "assistantText": last_text.unwrap_or_default(),
                    }),
                );
                res_env.node_id = caller_node.or_else(|| Some(engine.inner.config.node_id.clone()));
                res_env.correlation_id = Some(corr_id);
                engine.emit(res_env);
            });
        } else {
            self.emit_ack(corr_id, Some(target_session_id.clone()), None);
            tokio::spawn(async move {
                engine.run_prompt_turn(sid_clone, item).await;
            });
        }
    }

    async fn run_prompt_turn(&self, session_id: String, initial_item: QueuedPrompt) {
        let mut next_item = Some(initial_item);

        while let Some(item) = next_item.take() {
            // 1. Apply user prompt into state & emit delta.
            {
                let mut map = self.inner.sessions.lock().await;
                let Some(sess) = map.get_mut(&session_id) else {
                    return;
                };
                let ops = sess.state.apply_user_prompt_rich(
                    item.prompt.clone(),
                    &now_rfc3339(),
                    false,
                    item.attachments,
                    item.invoked_skill_label,
                    item.compat_notice,
                    item.source_session_id,
                    item.source_session_title,
                    item.delegation_depth,
                    item.sender_device_name,
                );
                self.push_ops_and_maybe_flush(sess, ops);
            }

            // 2. Ensure live ACP connection via 3-tier cold resume.
            let (client, acp_sid) = match self.ensure_connected(&session_id).await {
                Ok(pair) => pair,
                Err(err) => {
                    self.mark_session_error(&session_id, err.to_string()).await;
                    return;
                }
            };

            // 3. Build prompt blocks (prepending cross-provider delta or full handoff preamble).
            let handoff_prefix = {
                let mut map = self.inner.sessions.lock().await;
                map.get_mut(&session_id)
                    .and_then(|s| s.pending_handoff_context.take())
            };
            let mut prompt_blocks = if item.blocks.is_empty() {
                vec![ContentBlock::Text { text: item.prompt }]
            } else {
                item.blocks
            };
            if let Some(prefix) = handoff_prefix.filter(|p| !p.trim().is_empty()) {
                if let Some(ContentBlock::Text { text }) = prompt_blocks
                    .iter_mut()
                    .find(|b| matches!(b, ContentBlock::Text { .. }))
                {
                    *text = format!("{prefix}\n\n{text}");
                } else {
                    prompt_blocks.insert(0, ContentBlock::Text { text: prefix });
                }
            }

            let turn_start = Instant::now();
            let prompt_res = client.prompt(&acp_sid, prompt_blocks).await;

            // Ensure no orphaned pending approvals linger after a turn settles or aborts.
            self.cancel_pending_approvals_for_session(&session_id).await;

            // 4. Finalize turn, update in-memory provider affinity, and drain FIFO queue if unpaused.
            match prompt_res {
                Ok(res) => {
                    let duration_ms = turn_start.elapsed().as_millis() as u64;
                    let queued_next = {
                        let mut map = self.inner.sessions.lock().await;
                        let Some(sess) = map.get_mut(&session_id) else {
                            return;
                        };
                        let mut ops =
                            sess.state
                                .apply_turn_result(&res, &now_rfc3339(), Some(duration_ms));
                        if let Some(aid) = sess.state.acp_session_id.clone() {
                            let agent_id = sess.state.header.agent_id.clone();
                            let entry_count = sess.state.entries.len() as u64;
                            sess.provider_affinities.insert(
                                agent_id,
                                ProviderAffinityRecord {
                                    acp_session_id: aid,
                                    synced_entry_count: entry_count,
                                },
                            );
                            ops.push(sess.affinities_replace_op());
                        }
                        let popped = if res.stop_reason == crate::acp::StopReason::Cancelled
                            || sess.is_queue_paused
                        {
                            None
                        } else {
                            let popped = sess.queued_prompts.pop_front();
                            if popped.is_some() {
                                sess.state.header.queued_prompt_count =
                                    sess.queued_prompts.len() as u32;
                                ops.push(sess.queue_replace_op());
                            }
                            popped
                        };
                        self.push_ops_and_maybe_flush(sess, ops);
                        if let Some(batch) =
                            sess.coalescer.flush(&session_id, sess.state.next_seq())
                        {
                            sess.delta_ring.push(batch.clone());
                            self.emit_delta(batch);
                        }
                        popped
                    };
                    next_item = queued_next;
                }
                Err(err) => {
                    self.mark_session_error(&session_id, err.to_string()).await;
                    return;
                }
            }
        }
    }

    /// Lazily connects a cold session using 3-tier recovery:
    /// 1. `session/resume` (no replay)
    /// 2. `session/load` (with replay dedup)
    /// 3. `session/new` + compact delta handoff preamble
    async fn ensure_connected(&self, session_id: &str) -> Result<(AcpClient, String)> {
        let (
            agent_id,
            workspace_path,
            full_handoff_summary,
            delta_handoff_summary,
            affinity,
            mcp_servers,
            system_prompt,
            env_overrides,
        ) = {
            let mut map = self.inner.sessions.lock().await;
            let sess = map
                .get_mut(session_id)
                .ok_or_else(|| AcpdError::NotFound(format!("session \"{session_id}\"")))?;
            if let (Some(live), Some(acp_sid)) = (&sess.live, &sess.state.acp_session_id) {
                if !live.client.peer().is_closed() {
                    return Ok((live.client.clone(), acp_sid.clone()));
                }
            }
            sess.state.header.status = SessionStatus::Connecting;
            // Exclude the current turn's just-appended UserPrompt when building
            // full or delta handoff summaries so the active prompt never echoes itself.
            let prior_entries = match sess.state.entries.last() {
                Some(TranscriptEntry::UserPrompt { .. }) => {
                    &sess.state.entries[..sess.state.entries.len().saturating_sub(1)]
                }
                _ => &sess.state.entries[..],
            };
            let agent_id = sess.state.header.agent_id.clone();
            let aff = sess.provider_affinities.get(&agent_id).cloned();
            let full_summary = build_handoff_summary(prior_entries, false).or_else(|| {
                sess.hydrated_fallback_summary.clone().map(|raw| {
                    if raw.contains("<polyglot_handoff_context>") {
                        raw
                    } else {
                        format!("<polyglot_handoff_context>\n{raw}\n</polyglot_handoff_context>")
                    }
                })
            });
            let delta_summary = aff.as_ref().and_then(|record| {
                let synced = record.synced_entry_count as usize;
                if synced < prior_entries.len() {
                    build_handoff_summary(&prior_entries[synced..], true)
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
            )
        };

        let manifest = self.find_manifest(&agent_id).await.ok_or_else(|| {
            AcpdError::NotFound(format!("provider manifest \"{agent_id}\" not loaded"))
        })?;

        let connected = self
            .inner
            .transport_factory
            .connect(&manifest, &workspace_path, &env_overrides)
            .await?;
        let client = AcpClient::new(connected.peer);

        // Spawn inbound event pump BEFORE initialize/load so notifications arrive in order.
        self.spawn_peer_event_pump(session_id.to_string(), connected.events);

        let client_meta = if manifest.capabilities.client_initialize_meta.is_null() {
            None
        } else {
            Some(manifest.capabilities.client_initialize_meta.clone())
        };
        let init_timeout = Duration::from_secs(manifest.launch.connect_timeout_secs.max(5));
        let init_result = tokio::time::timeout(
            init_timeout,
            client.initialize("polyglot-acpd", env!("CARGO_PKG_VERSION"), client_meta),
        )
        .await
        .map_err(|_| AcpdError::Timeout(format!("{} initialize timed out", manifest.name)))??;

        let allow_http_mcp = init_result.supports_http_mcp()
            || manifest.capabilities.force_http_mcp
            || matches!(
                manifest.provider_kind,
                crate::hub::AgentProviderKind::Antigravity | crate::hub::AgentProviderKind::Codex
            );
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
                if init_result.has_session_capability("resume") {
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
        let (pref_model, pref_thought, pref_mode) = {
            let mut map = self.inner.sessions.lock().await;
            let mut prefs = (None, None, None);
            if let Some(sess) = map.get_mut(session_id) {
                let mut ops = sess
                    .state
                    .apply_session_new(&session_result, &now_rfc3339());
                if !acp_sid.is_empty() {
                    let synced = sess
                        .provider_affinities
                        .get(&agent_id)
                        .filter(|a| a.acp_session_id == acp_sid)
                        .map(|a| a.synced_entry_count)
                        .unwrap_or(0);
                    sess.provider_affinities.insert(
                        agent_id.clone(),
                        ProviderAffinityRecord {
                            acp_session_id: acp_sid.clone(),
                            synced_entry_count: synced,
                        },
                    );
                    ops.push(sess.affinities_replace_op());
                }
                if sess.bypass_permissions {
                    sess.state.header.current_mode_id =
                        Some(BYPASS_PERMISSIONS_MODE_ID.to_string());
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
                sess.live = Some(LiveAgentHandle {
                    client: client.clone(),
                    init_result,
                    child: connected.child,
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
        // `acpd-daemon` nodes advertise real models/effort/modes with zero startup spawn cost.
        if (!observed_config_options.is_empty() || observed_tier.is_some())
            && self
                .cache_agent_capabilities(
                    &agent_id,
                    &observed_config_options,
                    None,
                    observed_tier,
                    None,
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

    async fn apply_initial_session_preferences(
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
            if slot == "mode" && desired == BYPASS_PERMISSIONS_MODE_ID {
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

    fn spawn_peer_event_pump(&self, session_id: String, mut events: mpsc::Receiver<PeerEvent>) {
        let engine = self.clone();
        tokio::spawn(async move {
            while let Some(ev) = events.recv().await {
                match ev {
                    PeerEvent::Notification { method, params } => {
                        if matches!(
                            method.as_str(),
                            "session/update"
                                | "_x.ai/session/update"
                                | "_x.ai/session_notification"
                        ) {
                            let Some(val) = params else { continue };
                            let Ok(notif) =
                                serde_json::from_value::<SessionUpdateNotification>(val)
                            else {
                                continue;
                            };
                            let parsed = parse_session_update(&notif.update);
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
                                let ops = sess.state.apply_update(&parsed, &now_rfc3339());
                                engine.push_ops_and_maybe_flush(sess, ops);
                            }
                        }
                    }
                    PeerEvent::IncomingRequest(req) => {
                        engine.handle_agent_incoming_request(&session_id, req).await;
                    }
                    PeerEvent::ProtocolError(msg) => {
                        warn!(session_id = %session_id, error = %msg, "ACP protocol error");
                    }
                    PeerEvent::Closed => {
                        engine
                            .cancel_pending_approvals_for_session(&session_id)
                            .await;
                        let mut map = engine.inner.sessions.lock().await;
                        if let Some(sess) = map.get_mut(&session_id) {
                            let was_live = sess.live.take().is_some();
                            sess.state.header.is_connected = false;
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

    async fn handle_agent_incoming_request(
        &self,
        session_id: &str,
        req: crate::transport::IncomingRequest,
    ) {
        let approval_id = format!("apr_{}", Uuid::new_v4().simple());
        let now = now_rfc3339();

        match req.method.as_str() {
            "session/request_permission" => {
                let Some(params) = req.params else {
                    let _ = req
                        .responder
                        .reply_error(JsonRpcError {
                            code: error_codes::INVALID_PARAMS,
                            message: "Missing params for session/request_permission".to_string(),
                            data: None,
                        })
                        .await;
                    return;
                };
                let parsed: PermissionRequest = match serde_json::from_value(params) {
                    Ok(p) => p,
                    Err(err) => {
                        let _ = req
                            .responder
                            .reply_error(JsonRpcError {
                                code: error_codes::INVALID_PARAMS,
                                message: err.to_string(),
                                data: None,
                            })
                            .await;
                        return;
                    }
                };

                // Honor session-level bypass-permissions policy immediately with zero round-trip.
                let bypass = {
                    let map = self.inner.sessions.lock().await;
                    map.get(session_id)
                        .map(|s| s.bypass_permissions)
                        .unwrap_or(false)
                };
                if bypass {
                    if let Some(opt_id) = pick_auto_allow_option(&parsed.options) {
                        let _ = req
                            .responder
                            .reply_result(json!({
                                "outcome": { "outcome": "selected", "optionId": opt_id }
                            }))
                            .await;
                        return;
                    }
                }

                let tc_title = parsed
                    .tool_call
                    .get("title")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                let tc_id = parsed
                    .tool_call
                    .get("toolCallId")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                let tc_kind = parsed
                    .tool_call
                    .get("kind")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                let event = ApprovalRequestedEvent {
                    approval_id: approval_id.clone(),
                    node_id: Some(self.inner.config.node_id.clone()),
                    session_id: session_id.to_string(),
                    kind: ApprovalKind::Permission,
                    received_at: now,
                    expires_at: None,
                    permission: Some(PendingPermissionPayload {
                        tool_call_id: tc_id,
                        tool_name: tc_title.clone(),
                        title: tc_title,
                        kind: tc_kind,
                        command_preview: None,
                        tool_call: parsed.tool_call,
                        options: parsed.options,
                    }),
                    question: None,
                };
                self.register_and_emit_approval(
                    session_id,
                    approval_id,
                    event,
                    req.responder,
                    ApprovalResponderKind::Permission,
                )
                .await;
            }
            "elicitation/create" => {
                let parsed: ElicitationRequest = match req
                    .params
                    .ok_or_else(|| "missing params".to_string())
                    .and_then(|v| serde_json::from_value(v).map_err(|e| e.to_string()))
                {
                    Ok(p) => p,
                    Err(msg) => {
                        let _ = req
                            .responder
                            .reply_error(JsonRpcError {
                                code: error_codes::INVALID_PARAMS,
                                message: msg,
                                data: None,
                            })
                            .await;
                        return;
                    }
                };
                let event = ApprovalRequestedEvent {
                    approval_id: approval_id.clone(),
                    node_id: Some(self.inner.config.node_id.clone()),
                    session_id: session_id.to_string(),
                    kind: ApprovalKind::Question,
                    received_at: now,
                    expires_at: None,
                    permission: None,
                    question: serde_json::to_value(parsed).ok(),
                };
                self.register_and_emit_approval(
                    session_id,
                    approval_id,
                    event,
                    req.responder,
                    ApprovalResponderKind::Elicitation,
                )
                .await;
            }
            "_x.ai/ask_user_question" => {
                let parsed: GrokAskUserQuestionParams = match req
                    .params
                    .ok_or_else(|| "missing params".to_string())
                    .and_then(|v| serde_json::from_value(v).map_err(|e| e.to_string()))
                {
                    Ok(p) => p,
                    Err(msg) => {
                        let _ = req
                            .responder
                            .reply_error(JsonRpcError {
                                code: error_codes::INVALID_PARAMS,
                                message: msg,
                                data: None,
                            })
                            .await;
                        return;
                    }
                };
                let (elicit, question_keys) = normalize_grok_ask_user_question(&parsed);
                let event = ApprovalRequestedEvent {
                    approval_id: approval_id.clone(),
                    node_id: Some(self.inner.config.node_id.clone()),
                    session_id: session_id.to_string(),
                    kind: ApprovalKind::Question,
                    received_at: now,
                    expires_at: None,
                    permission: None,
                    question: serde_json::to_value(elicit).ok(),
                };
                self.register_and_emit_approval(
                    session_id,
                    approval_id,
                    event,
                    req.responder,
                    ApprovalResponderKind::GrokAskUser { question_keys },
                )
                .await;
            }
            other => {
                let _ = req
                    .responder
                    .reply_error(JsonRpcError {
                        code: error_codes::METHOD_NOT_FOUND,
                        message: format!("Client does not implement method \"{other}\"."),
                        data: None,
                    })
                    .await;
            }
        }
    }

    fn emit_approval_requested(&self, event: &ApprovalRequestedEvent) {
        let mut env = Envelope::new(
            new_msg_id(),
            "approval.requested",
            now_rfc3339(),
            serde_json::to_value(event).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        self.emit(env);
    }

    async fn cancel_pending_approvals_for_session(&self, session_id: &str) {
        let drained: Vec<PendingApprovalEntry> = {
            let mut approvals = self.inner.approvals.lock().await;
            let keys: Vec<String> = approvals
                .iter()
                .filter(|(_, entry)| entry.event.session_id == session_id)
                .map(|(k, _)| k.clone())
                .collect();
            keys.into_iter()
                .filter_map(|k| approvals.remove(&k))
                .collect()
        };

        if drained.is_empty() {
            return;
        }

        {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(session_id) {
                sess.state.header.has_pending_permission = false;
                sess.state.header.has_pending_question = false;
                if sess.state.header.status == SessionStatus::NeedsPermission {
                    sess.state.header.status = SessionStatus::Running;
                    sess.state.header.activity_state = AgentActivityState::Working;
                    self.push_ops_and_maybe_flush(
                        sess,
                        vec![TranscriptDeltaOp::StatusUpdate {
                            status: SessionStatus::Running,
                            activity_state: AgentActivityState::Working,
                            detail: None,
                            last_stop_reason: None,
                        }],
                    );
                }
            }
        }

        for entry in drained {
            let (wire_result, outcome) = match entry.kind {
                ApprovalResponderKind::Permission => (
                    json!({ "outcome": { "outcome": "cancelled" } }),
                    ApprovalOutcome::PermissionCancelled,
                ),
                ApprovalResponderKind::Elicitation => (
                    json!({ "action": "cancel" }),
                    ApprovalOutcome::ElicitationCancel,
                ),
                ApprovalResponderKind::GrokAskUser { .. } => (
                    json!({ "outcome": "cancelled" }),
                    ApprovalOutcome::ElicitationCancel,
                ),
            };
            let _ = entry.responder.reply_result(wire_result).await;

            let resolved = ApprovalResolvedEvent {
                approval_id: entry.event.approval_id,
                node_id: Some(self.inner.config.node_id.clone()),
                session_id: entry.event.session_id,
                winner_device_id: None,
                resolved_at: now_rfc3339(),
                outcome,
                already_resolved: false,
            };
            let mut env = Envelope::new(
                new_msg_id(),
                "approval.resolved",
                now_rfc3339(),
                serde_json::to_value(resolved).unwrap_or_else(|_| json!({})),
            );
            env.node_id = Some(self.inner.config.node_id.clone());
            self.emit(env);
        }
    }

    async fn register_and_emit_approval(
        &self,
        session_id: &str,
        approval_id: String,
        event: ApprovalRequestedEvent,
        responder: RequestResponder,
        kind: ApprovalResponderKind,
    ) {
        {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(session_id) {
                match event.kind {
                    ApprovalKind::Permission => sess.state.header.has_pending_permission = true,
                    ApprovalKind::Question => sess.state.header.has_pending_question = true,
                    ApprovalKind::CrossSessionDispatch => {}
                }
                sess.state.header.status = SessionStatus::NeedsPermission;
                sess.state.header.activity_state = AgentActivityState::NeedsPermission;
                self.push_ops_and_maybe_flush(
                    sess,
                    vec![TranscriptDeltaOp::StatusUpdate {
                        status: SessionStatus::NeedsPermission,
                        activity_state: AgentActivityState::NeedsPermission,
                        detail: None,
                        last_stop_reason: None,
                    }],
                );
            }
        }

        let event_for_emit = event.clone();
        self.inner.approvals.lock().await.insert(
            approval_id,
            PendingApprovalEntry {
                event,
                responder,
                kind,
            },
        );
        self.emit_approval_requested(&event_for_emit);
    }

    async fn mark_session_error(&self, session_id: &str, message: String) {
        self.cancel_pending_approvals_for_session(session_id).await;
        let mut map = self.inner.sessions.lock().await;
        if let Some(sess) = map.get_mut(session_id) {
            let now = now_rfc3339();
            let mut ops = sess
                .state
                .finalize_all_open_entries(&now, crate::acp::ToolCallStatus::Failed);
            sess.state.header.status = SessionStatus::Error;
            sess.state.header.activity_state = AgentActivityState::Error;
            sess.state.header.updated_at = Some(now);
            ops.push(TranscriptDeltaOp::StatusUpdate {
                status: SessionStatus::Error,
                activity_state: AgentActivityState::Error,
                detail: Some(message),
                last_stop_reason: None,
            });
            if !sess.queued_prompts.is_empty() {
                sess.is_queue_paused = true;
                sess.queue_pause_reason = Some("error".to_string());
                ops.push(sess.queue_replace_op());
            }
            self.push_ops_and_maybe_flush(sess, ops);
        }
    }

    fn push_ops_and_maybe_flush(&self, sess: &mut ManagedSession, ops: Vec<TranscriptDeltaOp>) {
        if ops.is_empty() {
            return;
        }
        let mut should_flush = false;
        for op in ops {
            if sess.coalescer.push(op) {
                should_flush = true;
            }
        }
        if should_flush {
            let sid = sess.state.header.id.clone();
            let seq = sess.state.next_seq();
            if let Some(batch) = sess.coalescer.flush(&sid, seq) {
                sess.delta_ring.push(batch.clone());
                self.emit_delta(batch);
            }
        } else if !sess.coalescer.is_empty() {
            self.inner.flush_pending.store(true, Ordering::Release);
            self.inner.flush_notify.notify_one();
        }
    }

    async fn flush_due_deltas(&self) -> bool {
        let now = Instant::now();
        let mut map = self.inner.sessions.lock().await;
        let mut any_remaining = false;
        for (sid, sess) in map.iter_mut() {
            if sess.coalescer.should_flush(now) {
                let seq = sess.state.next_seq();
                if let Some(batch) = sess.coalescer.flush(sid, seq) {
                    sess.delta_ring.push(batch.clone());
                    self.emit_delta(batch);
                }
            } else if !sess.coalescer.is_empty() {
                any_remaining = true;
            }
        }
        any_remaining
    }

    fn emit_delta(&self, delta: crate::hub::SessionDelta) {
        let mut env = Envelope::new(
            new_msg_id(),
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(delta).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        self.emit(env);
    }

    fn emit_ack(
        &self,
        correlation_id: String,
        detail: Option<String>,
        session: Option<SessionHeader>,
    ) {
        self.emit_ack_extra(correlation_id, detail, session, BTreeMap::new());
    }

    fn emit_ack_extra(
        &self,
        correlation_id: String,
        detail: Option<String>,
        session: Option<SessionHeader>,
        extra: BTreeMap<String, Value>,
    ) {
        let payload = AckPayload {
            ok: true,
            detail,
            session,
            extra,
        };
        let mut env = Envelope::new(
            new_msg_id(),
            "ack",
            now_rfc3339(),
            serde_json::to_value(payload).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        env.correlation_id = Some(correlation_id);
        self.emit(env);
    }

    fn emit_error(&self, correlation_id: String, code: &str, message: String) {
        let payload = ErrorPayload {
            code: code.to_string(),
            message,
            retryable: false,
            details: None,
        };
        let mut env = Envelope::new(
            new_msg_id(),
            "error",
            now_rfc3339(),
            serde_json::to_value(payload).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        env.correlation_id = Some(correlation_id);
        self.emit(env);
    }

    fn emit(&self, env: Envelope) {
        let _ = self.inner.outbound_tx.send(env);
    }

    async fn find_manifest(&self, agent_id: &str) -> Option<ProviderManifest> {
        self.inner
            .manifests
            .lock()
            .await
            .iter()
            .find(|m| m.id == agent_id)
            .cloned()
    }
}

fn pick_auto_allow_option(options: &[PermissionOption]) -> Option<String> {
    options
        .iter()
        .find(|o| o.kind == "allow_always")
        .or_else(|| options.iter().find(|o| o.kind == "allow_once"))
        .or_else(|| {
            options
                .iter()
                .find(|o| !o.kind.to_lowercase().contains("reject"))
        })
        .map(|o| o.option_id.clone())
}

fn build_session_snapshot(
    sess: &ManagedSession,
    pending_approvals: Vec<ApprovalRequestedEvent>,
) -> SessionSnapshotEvent {
    SessionSnapshotEvent {
        header: sess.state.header.clone(),
        seq: sess.state.seq,
        entries: sess.state.entries.clone(),
        plan: sess.state.plan.clone(),
        usage: Some(sess.state.usage.clone()),
        goal: sess.state.goal.clone(),
        config_options: sess.state.config_options.clone(),
        available_commands: sess.state.available_commands.clone(),
        pending_approvals,
        acp_session_id: sess.state.acp_session_id.clone(),
        provider_affinities: sess.provider_affinities.clone(),
        queued_prompts: sess.queue_records(),
        is_queue_paused: sess.is_queue_paused,
        queue_pause_reason: sess.queue_pause_reason.clone(),
        bypass_permissions: sess.bypass_permissions,
    }
}

fn probe_agents(manifests: &[ProviderManifest]) -> Vec<AgentDescriptor> {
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
                config_options: Vec::new(),
                available_commands: Vec::new(),
                model_config_options: BTreeMap::new(),
            }
        })
        .collect()
}

fn is_model_config_option(opt: &ConfigOption) -> bool {
    opt.category
        .as_deref()
        .is_some_and(|c| c.eq_ignore_ascii_case("model"))
        || opt.id.eq_ignore_ascii_case("model")
}

fn is_thought_config_option(opt: &ConfigOption) -> bool {
    let cat = opt.category.as_deref().unwrap_or("");
    cat.eq_ignore_ascii_case("thought_level")
        || opt.id.eq_ignore_ascii_case("thought_level")
        || opt.id.eq_ignore_ascii_case("reasoning_effort")
        || opt.id.eq_ignore_ascii_case("thinking_level")
}

fn is_mode_config_option(opt: &ConfigOption) -> bool {
    opt.category
        .as_deref()
        .is_some_and(|c| c.eq_ignore_ascii_case("mode"))
        || opt.id.eq_ignore_ascii_case("mode")
}

fn slim_model_config_options(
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

fn project_config_options_for_model(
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

fn apply_preferences_to_config_options(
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

fn merge_preserved_agent_capabilities(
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

fn build_handoff_summary(entries: &[TranscriptEntry], is_delta: bool) -> Option<String> {
    if entries.is_empty() {
        return None;
    }

    // Collect dialogue turns separately so verbose tool calls / thoughts / handoff
    // dividers never evict actual User/Assistant conversation history.
    let mut dialogue: Vec<String> = Vec::new();
    let mut touched_files: Vec<String> = Vec::new();

    for entry in entries {
        match entry {
            TranscriptEntry::UserPrompt { text, .. } => {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    dialogue.push(format!("- User: {}", truncate_chars(trimmed, 800)));
                }
            }
            TranscriptEntry::AssistantMessage {
                text,
                agent_id,
                model_label,
                ..
            } => {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    let speaker = match (
                        agent_id.as_deref().filter(|s| !s.trim().is_empty()),
                        model_label.as_deref().filter(|s| !s.trim().is_empty()),
                    ) {
                        (Some(aid), Some(ml)) => format!("Assistant ({aid} / {ml})"),
                        (Some(aid), None) => format!("Assistant ({aid})"),
                        (None, Some(ml)) => format!("Assistant ({ml})"),
                        (None, None) => "Assistant".to_string(),
                    };
                    dialogue.push(format!("- {speaker}: {}", truncate_chars(trimmed, 1200)));
                }
            }
            TranscriptEntry::LocalShell {
                command,
                stdout,
                stderr,
                exit_code,
                shared_with_agent,
                ..
            } if *shared_with_agent => {
                let mut snippet = format!("- Local Shell (`{}`", truncate_chars(command, 160));
                if let Some(code) = exit_code {
                    snippet.push_str(&format!(", exit {code}"));
                }
                snippet.push(')');
                let out = if !stdout.trim().is_empty() {
                    stdout.trim()
                } else {
                    stderr.trim()
                };
                if !out.is_empty() {
                    snippet.push_str(&format!(": {}", truncate_chars(out, 240)));
                }
                dialogue.push(snippet);
            }
            TranscriptEntry::ToolCall {
                locations, content, ..
            } => {
                for loc in locations {
                    if !loc.path.trim().is_empty()
                        && !touched_files.iter().any(|p| p == &loc.path)
                        && touched_files.len() < 12
                    {
                        touched_files.push(loc.path.clone());
                    }
                }
                for item in content {
                    if let crate::acp::ToolCallContent::Diff { path, .. } = item {
                        if !path.trim().is_empty()
                            && !touched_files.iter().any(|p| p == path)
                            && touched_files.len() < 12
                        {
                            touched_files.push(path.clone());
                        }
                    }
                }
            }
            _ => {}
        }
    }

    if dialogue.is_empty() && touched_files.is_empty() {
        return None;
    }

    let kept_dialogue = if dialogue.len() > 20 {
        &dialogue[dialogue.len() - 20..]
    } else {
        &dialogue[..]
    };

    let mut sections = Vec::new();
    sections.push("<polyglot_handoff_context>".to_string());
    if is_delta {
        sections.push("## Updates Since Your Last Turn (via Other Provider)".to_string());
        sections.push(
            "While you were paused in this same conversation thread, the user switched to other AI provider(s) and had the following turns. Treat them as part of this shared conversation:"
                .to_string(),
        );
    } else {
        sections.push("## Previous Conversation Summary".to_string());
        sections.push(
            "The user continued this same conversation thread from another AI provider/session. Treat the prior turns below as shared conversation context:"
                .to_string(),
        );
    }
    sections.extend(kept_dialogue.iter().cloned());
    if !touched_files.is_empty() {
        sections.push(String::new());
        sections.push("## Files Referenced / Modified".to_string());
        for path in &touched_files {
            sections.push(format!("- {path}"));
        }
    }
    sections.push("</polyglot_handoff_context>".to_string());
    Some(sections.join("\n"))
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        let mut out: String = s.chars().take(max_chars).collect();
        out.push_str("...");
        out
    }
}

fn current_platform() -> PlatformKind {
    if cfg!(target_os = "windows") {
        PlatformKind::Windows
    } else if cfg!(target_os = "macos") {
        PlatformKind::Macos
    } else {
        PlatformKind::Linux
    }
}

fn new_msg_id() -> String {
    format!("msg_{}", Uuid::new_v4().simple())
}

/// Converts Hub Protocol v1 `ComposerAttachment` payloads on `prompt.send` into ACP
/// [`ContentBlock`] items when the sender (such as `polyglot-web`) does not pre-build `blocks`.
fn build_blocks_from_attachments(
    prompt: &str,
    attachments: &[PromptAttachmentInput],
) -> Vec<ContentBlock> {
    let mut blocks = Vec::new();
    let mut context_notes = Vec::new();

    for att in attachments {
        match att.kind {
            ComposerAttachmentKind::Image => {
                if let Some(raw_b64) = att
                    .bytes_base64
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let (parsed_mime, data) = if let Some(rest) = raw_b64.strip_prefix("data:") {
                        if let Some((header, payload)) = rest.split_once(',') {
                            let mime = header
                                .split(';')
                                .next()
                                .map(str::trim)
                                .filter(|m| !m.is_empty())
                                .map(str::to_string);
                            (mime, payload.trim().to_string())
                        } else {
                            (None, raw_b64.to_string())
                        }
                    } else {
                        (None, raw_b64.to_string())
                    };
                    if !data.is_empty() {
                        let mime_type = att
                            .mime_type
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string)
                            .or(parsed_mime)
                            .unwrap_or_else(|| "image/png".to_string());
                        blocks.push(ContentBlock::Image {
                            data,
                            mime_type,
                            uri: None,
                        });
                        continue;
                    }
                }
                context_notes.push(format!("[Attached image: {}]", att.display_name));
            }
            ComposerAttachmentKind::File | ComposerAttachmentKind::Folder => {
                if let Some(raw_path) = att
                    .path
                    .as_deref()
                    .or(att.relative_path.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let uri = if raw_path.starts_with('/') {
                        format!("file://{raw_path}")
                    } else {
                        raw_path.to_string()
                    };
                    let name = att
                        .relative_path
                        .as_deref()
                        .unwrap_or(&att.display_name)
                        .to_string();
                    blocks.push(ContentBlock::ResourceLink {
                        uri,
                        name,
                        title: None,
                        description: if att.kind == ComposerAttachmentKind::Folder {
                            Some("Workspace folder reference".to_string())
                        } else {
                            None
                        },
                        mime_type: att.mime_type.clone(),
                        size: att.byte_size,
                    });
                }
            }
            ComposerAttachmentKind::Quote => {
                if let Some(quoted) = att
                    .quoted_text
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let mut attrs = Vec::new();
                    if let Some(sid) = att.source_session_id.as_deref().filter(|s| !s.is_empty()) {
                        attrs.push(format!("session_id=\"{sid}\""));
                    }
                    if let Some(eid) = att.source_entry_id.as_deref().filter(|s| !s.is_empty()) {
                        attrs.push(format!("entry_id=\"{eid}\""));
                    }
                    if let Some(turn) = att.turn_index {
                        attrs.push(format!("turn=\"{turn}\""));
                    }
                    if let Some(agent) = att.agent_id.as_deref().filter(|s| !s.is_empty()) {
                        attrs.push(format!("agent=\"{agent}\""));
                    }
                    let open = if attrs.is_empty() {
                        "<polyglot_quote>".to_string()
                    } else {
                        format!("<polyglot_quote {}>", attrs.join(" "))
                    };
                    context_notes.push(format!("{open}\n{quoted}\n</polyglot_quote>"));
                }
            }
            ComposerAttachmentKind::Session => {
                if let Some(sid) = att.source_session_id.as_deref().filter(|s| !s.is_empty()) {
                    context_notes.push(format!(
                        "[Referenced Session: {} (id={sid})]",
                        att.display_name
                    ));
                } else {
                    context_notes.push(format!("[Referenced Session: {}]", att.display_name));
                }
            }
        }
    }

    let trimmed_prompt = prompt.trim();
    let final_text = if context_notes.is_empty() {
        trimmed_prompt.to_string()
    } else if trimmed_prompt.is_empty() {
        context_notes.join("\n\n")
    } else {
        format!("{}\n\n{trimmed_prompt}", context_notes.join("\n\n"))
    };

    if !final_text.is_empty() || blocks.is_empty() {
        blocks.insert(0, ContentBlock::Text { text: final_text });
    }
    blocks
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    use super::*;
    use crate::acp::JsonRpcFrame;
    use crate::provider::load_provider_manifest_str;

    struct MockAcpFactory;

    impl AgentTransportFactory for MockAcpFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
            _env_overrides: &'a BTreeMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            Box::pin(async move {
                let (client_read, mut server_write) = tokio::io::duplex(16384);
                let (server_read, client_write) = tokio::io::duplex(16384);

                tokio::spawn(async move {
                    let mut reader = BufReader::new(server_read);
                    let mut line = String::new();
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let frame: JsonRpcFrame = match serde_json::from_str(line.trim()) {
                            Ok(f) => f,
                            Err(_) => {
                                line.clear();
                                continue;
                            }
                        };
                        line.clear();
                        match frame.method.as_deref() {
                            Some("initialize") => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": {
                                            "loadSession": true,
                                            "sessionCapabilities": { "resume": {} }
                                        },
                                        "agentInfo": { "name": "MockAgent", "version": "1.0.0" }
                                    }
                                });
                                server_write
                                    .write_all(format!("{resp}\n").as_bytes())
                                    .await
                                    .unwrap();
                            }
                            Some("session/new") => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "sessionId": "acp-mock-1" }
                                });
                                server_write
                                    .write_all(format!("{resp}\n").as_bytes())
                                    .await
                                    .unwrap();
                            }
                            Some("session/resume") => {
                                let sid = frame
                                    .params
                                    .as_ref()
                                    .and_then(|p| p["sessionId"].as_str())
                                    .unwrap_or("acp-resumed");
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "sessionId": sid }
                                });
                                server_write
                                    .write_all(format!("{resp}\n").as_bytes())
                                    .await
                                    .unwrap();
                            }
                            Some("session/prompt") => {
                                let perm = json!({
                                    "jsonrpc": "2.0",
                                    "id": 77,
                                    "method": "session/request_permission",
                                    "params": {
                                        "sessionId": "acp-mock-1",
                                        "toolCall": { "toolCallId": "tc1", "title": "Run tests", "kind": "execute" },
                                        "options": [
                                            { "optionId": "allow_once", "name": "Allow once", "kind": "allow_once" }
                                        ]
                                    }
                                });
                                server_write
                                    .write_all(format!("{perm}\n").as_bytes())
                                    .await
                                    .unwrap();
                                server_write.flush().await.unwrap();

                                let mut perm_reply = String::new();
                                reader.read_line(&mut perm_reply).await.unwrap();
                                let reply_frame: JsonRpcFrame =
                                    serde_json::from_str(perm_reply.trim()).unwrap();
                                assert_eq!(
                                    reply_frame.result.unwrap()["outcome"]["optionId"],
                                    "allow_once"
                                );

                                let chunk1 = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "acp-mock-1",
                                        "update": {
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": "All tests " }
                                        }
                                    }
                                });
                                let chunk2 = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "acp-mock-1",
                                        "update": {
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": "passed!" }
                                        }
                                    }
                                });
                                let done = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "stopReason": "end_turn" }
                                });
                                server_write
                                    .write_all(format!("{chunk1}\n{chunk2}\n{done}\n").as_bytes())
                                    .await
                                    .unwrap();
                            }
                            _ => {}
                        }
                        server_write.flush().await.unwrap();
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

    #[tokio::test]
    async fn full_stateless_engine_session_prompt_approval_hydrate_and_switch() {
        let yaml = include_str!("../../../spec/providers/antigravity.yaml");
        let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
        let engine = AcpdEngine::with_transport_factory(
            EngineConfig {
                node_id: "test-node".to_string(),
                node_name: "Test Node".to_string(),
                node_kind: NodeKind::AcpdDaemon,
                providers_dir: None,
                manifests: vec![manifest],
                coalesce_window_ms: 8,
            },
            Arc::new(MockAcpFactory),
        )
        .await
        .expect("engine");

        let mut rx = engine.subscribe_events();

        // 1. Create session via Hub Protocol v1 envelope with mcpServers passthrough.
        let create_env = Envelope::new(
            "req-create",
            "session.create",
            now_rfc3339(),
            json!({
                "workspacePath": "/repo",
                "agentId": "agy",
                "title": "Engine E2E",
                "mcpServers": [{ "name": "polyglot_plan", "url": "http://127.0.0.1:1234/mcp" }]
            }),
        );
        engine.handle_envelope(create_env).await;

        let session_id = loop {
            let ev = rx.recv().await.unwrap();
            if ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("req-create") {
                break ev.payload["session"]["id"].as_str().unwrap().to_string();
            }
        };

        // 2. Send prompt -> engine spawns mock ACP -> emits approval.requested.
        let prompt_env = Envelope::new(
            "req-prompt",
            "prompt.send",
            now_rfc3339(),
            json!({
                "sessionId": session_id,
                "prompt": "Run cargo test",
                "clientMessageId": "cmid-1",
                "senderDeviceName": "MacBook Pro"
            }),
        );
        engine.handle_envelope(prompt_env).await;

        let approval_id = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let ev = rx.recv().await.unwrap();
                if ev.message_type == "approval.requested" {
                    break ev.payload["approvalId"].as_str().unwrap().to_string();
                }
            }
        })
        .await
        .expect("approval requested");

        // 3. Approve permission -> agent finishes turn -> deltas stream + affinity recorded.
        let decide_env = Envelope::new(
            "req-approve",
            "approval.decide",
            now_rfc3339(),
            json!({
                "approvalId": approval_id,
                "sessionId": session_id,
                "decidedByDeviceId": "dev-phone",
                "outcome": { "kind": "permission_selected", "optionId": "allow_once" }
            }),
        );
        engine.handle_envelope(decide_env).await;

        let mut saw_done = false;
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Ok(ev) = rx.recv().await {
                if ev.message_type == "session.delta" {
                    if let Some(ops) = ev.payload["ops"].as_array() {
                        for op in ops {
                            if op["op"] == "status_update" && op["activityState"] == "done" {
                                saw_done = true;
                            }
                        }
                    }
                    if saw_done {
                        break;
                    }
                }
            }
        })
        .await
        .expect("turn finished");
        assert!(saw_done);

        // 4. Subscribe -> snapshot contains normalized transcript AND providerAffinities.
        let sub_env = Envelope::new(
            "req-sub",
            "session.subscribe",
            now_rfc3339(),
            json!({ "sessionId": session_id }),
        );
        engine.handle_envelope(sub_env).await;
        let snap = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let ev = rx.recv().await.unwrap();
                if ev.message_type == "session.snapshot" {
                    break ev;
                }
            }
        })
        .await
        .expect("snapshot");
        let entries = snap.payload["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0]["type"], "user_prompt");
        assert_eq!(entries[0]["senderDeviceName"], "MacBook Pro");
        assert_eq!(entries[1]["type"], "assistant_message");
        assert_eq!(entries[1]["text"], "All tests passed!");
        assert_eq!(
            snap.payload["providerAffinities"]["agy"]["acpSessionId"],
            "acp-mock-1"
        );

        // 5. Stateless cold hydrate with bypassPermissions auto-approves cleanly via Tier 1 resume!
        let hydrate_env = Envelope::new(
            "req-hydrate",
            "session.hydrate",
            now_rfc3339(),
            json!({
                "sessionId": "cold-sess-1",
                "agentId": "agy",
                "workspacePath": "/repo",
                "title": "Cold Hydrated",
                "initialSeq": 10,
                "bypassPermissions": true,
                "providerAffinities": {
                    "agy": { "acpSessionId": "acp-saved-99", "syncedEntryCount": 2 }
                }
            }),
        );
        engine.handle_envelope(hydrate_env).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let ev = rx.recv().await.unwrap();
                if ev.correlation_id.as_deref() == Some("req-hydrate") {
                    assert_eq!(ev.payload["detail"], "session_hydrated");
                    break;
                }
            }
        })
        .await
        .expect("hydrated ack");

        engine
            .handle_envelope(Envelope::new(
                "req-cold-prompt",
                "prompt.send",
                now_rfc3339(),
                json!({ "sessionId": "cold-sess-1", "prompt": "Resume me" }),
            ))
            .await;

        let mut cold_done = false;
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Ok(ev) = rx.recv().await {
                if ev.message_type == "session.delta" && ev.payload["sessionId"] == "cold-sess-1" {
                    assert!(ev.payload["seq"].as_u64().unwrap() > 10);
                    if let Some(ops) = ev.payload["ops"].as_array() {
                        if ops
                            .iter()
                            .any(|op| op["op"] == "status_update" && op["activityState"] == "done")
                        {
                            cold_done = true;
                            break;
                        }
                    }
                }
            }
        })
        .await
        .expect("cold turn finished via bypassPermissions");
        assert!(cold_done);
    }

    #[tokio::test]
    async fn engine_recognizes_desktop_host_rpcs_with_structured_error() {
        let engine = AcpdEngine::new(EngineConfig::default())
            .await
            .expect("engine");
        let mut rx = engine.subscribe_events();

        for msg_type in [
            "session.shell",
            "shell.highlight",
            "shell.complete",
            "node.skills.list",
            "node.file.read",
            "node.file.write",
            "node.mcp.call",
        ] {
            let req_id = format!("req-{msg_type}");
            let env = Envelope::new(req_id.clone(), msg_type, now_rfc3339(), json!({}));
            engine.handle_envelope(env).await;

            let reply = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let ev = rx.recv().await.unwrap();
                    if ev.correlation_id.as_deref() == Some(req_id.as_str()) {
                        break ev;
                    }
                }
            })
            .await
            .expect("error reply");
            assert_eq!(reply.message_type, "error");
            assert_eq!(reply.payload["code"], "unsupported_in_headless_acpd");
        }
    }

    #[tokio::test]
    async fn cross_provider_relay_propagates_full_and_delta_handoff_across_round_trips() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        struct RecordingRelayFactory {
            prompts: Arc<Mutex<Vec<(String, String)>>>,
            resumed_ids: Arc<Mutex<Vec<(String, String)>>>,
            seq: Arc<AtomicUsize>,
        }

        impl AgentTransportFactory for RecordingRelayFactory {
            fn connect<'a>(
                &'a self,
                manifest: &'a ProviderManifest,
                _cwd: &'a str,
                _env_overrides: &'a BTreeMap<String, String>,
            ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
                let provider_id = manifest.id.clone();
                let prompts = Arc::clone(&self.prompts);
                let resumed_ids = Arc::clone(&self.resumed_ids);
                let seq = Arc::clone(&self.seq);
                Box::pin(async move {
                    let (client_read, mut server_write) = tokio::io::duplex(65536);
                    let (server_read, client_write) = tokio::io::duplex(65536);
                    tokio::spawn(async move {
                        let mut reader = BufReader::new(server_read);
                        let mut line = String::new();
                        while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                            let frame: JsonRpcFrame = match serde_json::from_str(line.trim()) {
                                Ok(f) => f,
                                Err(_) => {
                                    line.clear();
                                    continue;
                                }
                            };
                            line.clear();
                            match frame.method.as_deref() {
                                Some("initialize") => {
                                    let resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": frame.id,
                                        "result": {
                                            "protocolVersion": 1,
                                            "agentInfo": { "name": provider_id, "version": "1.0" },
                                            "agentCapabilities": {
                                                "sessionCapabilities": { "resume": {} }
                                            }
                                        }
                                    });
                                    server_write
                                        .write_all(format!("{resp}\n").as_bytes())
                                        .await
                                        .unwrap();
                                }
                                Some("session/new") => {
                                    let n = seq.fetch_add(1, AtomicOrdering::SeqCst) + 1;
                                    let sid = format!("acp-{provider_id}-{n}");
                                    let resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": frame.id,
                                        "result": { "sessionId": sid }
                                    });
                                    server_write
                                        .write_all(format!("{resp}\n").as_bytes())
                                        .await
                                        .unwrap();
                                }
                                Some("session/resume") => {
                                    let sid = frame
                                        .params
                                        .as_ref()
                                        .and_then(|p| p.get("sessionId"))
                                        .and_then(Value::as_str)
                                        .unwrap_or("resumed")
                                        .to_string();
                                    resumed_ids
                                        .lock()
                                        .await
                                        .push((provider_id.clone(), sid.clone()));
                                    let resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": frame.id,
                                        "result": { "sessionId": sid }
                                    });
                                    server_write
                                        .write_all(format!("{resp}\n").as_bytes())
                                        .await
                                        .unwrap();
                                }
                                Some("session/prompt") => {
                                    let text = frame
                                        .params
                                        .as_ref()
                                        .and_then(|p| p.get("prompt"))
                                        .and_then(Value::as_array)
                                        .map(|arr| {
                                            arr.iter()
                                                .filter_map(|b| {
                                                    b.get("text").and_then(Value::as_str)
                                                })
                                                .collect::<Vec<_>>()
                                                .join("\n")
                                        })
                                        .unwrap_or_default();
                                    prompts.lock().await.push((provider_id.clone(), text));
                                    let sid = frame
                                        .params
                                        .as_ref()
                                        .and_then(|p| p.get("sessionId"))
                                        .and_then(Value::as_str)
                                        .unwrap_or("s")
                                        .to_string();
                                    // Emit 10 verbose tool calls + 1 assistant message to verify
                                    // tool calls never evict dialogue turns from handoff summaries.
                                    for i in 0..10 {
                                        let tc = json!({
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {
                                                "sessionId": sid,
                                                "update": {
                                                    "sessionUpdate": "tool_call",
                                                    "toolCallId": format!("tc-{provider_id}-{i}"),
                                                    "title": format!("Step {i}"),
                                                    "status": "completed"
                                                }
                                            }
                                        });
                                        server_write
                                            .write_all(format!("{tc}\n").as_bytes())
                                            .await
                                            .unwrap();
                                    }
                                    let info = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": sid,
                                            "update": {
                                                "sessionUpdate": "session_info_update",
                                                "title": format!("Auto Title from {provider_id}")
                                            }
                                        }
                                    });
                                    let msg = json!({
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {
                                            "sessionId": sid,
                                            "update": {
                                                "sessionUpdate": "agent_message_chunk",
                                                "content": {
                                                    "type": "text",
                                                    "text": format!("Reply from {provider_id}")
                                                }
                                            }
                                        }
                                    });
                                    let done = json!({
                                        "jsonrpc": "2.0",
                                        "id": frame.id,
                                        "result": { "stopReason": "end_turn" }
                                    });
                                    server_write
                                        .write_all(format!("{info}\n{msg}\n{done}\n").as_bytes())
                                        .await
                                        .unwrap();
                                }
                                _ => {}
                            }
                            server_write.flush().await.unwrap();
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

        let make_manifest = |id: &str, name: &str| {
            load_provider_manifest_str(
                &format!(
                    r#"
schema_version: 1
id: {id}
name: {name}
provider_kind: {id}
launch:
  command: {id}
  args: ["acp"]
"#
                ),
                id,
            )
            .unwrap()
        };

        let prompts = Arc::new(Mutex::new(Vec::new()));
        let resumed_ids = Arc::new(Mutex::new(Vec::new()));
        let factory = Arc::new(RecordingRelayFactory {
            prompts: Arc::clone(&prompts),
            resumed_ids: Arc::clone(&resumed_ids),
            seq: Arc::new(AtomicUsize::new(0)),
        });

        let engine = AcpdEngine::with_transport_factory(
            EngineConfig {
                node_id: "relay-node".into(),
                node_name: "Relay Test".into(),
                node_kind: NodeKind::Desktop,
                providers_dir: None,
                manifests: vec![
                    load_provider_manifest_str(
                        r#"
schema_version: 1
id: agy
name: Antigravity
provider_kind: antigravity
launch:
  command: agy
  args: ["acp"]
"#,
                        "agy",
                    )
                    .unwrap(),
                    make_manifest("codex", "Codex"),
                    make_manifest("grok", "Grok"),
                ],
                coalesce_window_ms: 8,
            },
            factory,
        )
        .await
        .expect("engine");
        let mut rx = engine.subscribe_events();

        async fn wait_turn_done(rx: &mut broadcast::Receiver<Envelope>, sid: &str) {
            tokio::time::timeout(Duration::from_secs(5), async {
                while let Ok(ev) = rx.recv().await {
                    if ev.message_type == "session.delta"
                        && ev.payload["sessionId"] == sid
                        && ev.payload["ops"].as_array().is_some_and(|ops| {
                            ops.iter()
                                .any(|o| o["op"] == "status_update" && o["activityState"] == "done")
                        })
                    {
                        break;
                    }
                }
            })
            .await
            .expect("turn done");
        }

        engine
            .handle_envelope(Envelope::new(
                "c1",
                "session.create",
                now_rfc3339(),
                json!({ "sessionId": "relay-1", "agentId": "agy", "workspacePath": "/repo" }),
            ))
            .await;

        // Turn 1: agy
        engine
            .handle_envelope(Envelope::new(
                "p1",
                "prompt.send",
                now_rfc3339(),
                json!({ "sessionId": "relay-1", "prompt": "Codeword ALPHA-1" }),
            ))
            .await;
        wait_turn_done(&mut rx, "relay-1").await;

        // Switch agy -> codex (first visit: full handoff must include agy's turn)
        engine
            .handle_envelope(Envelope::new(
                "sw1",
                "session.switch_provider",
                now_rfc3339(),
                json!({ "sessionId": "relay-1", "targetAgentId": "codex", "targetAgentName": "Codex" }),
            ))
            .await;
        engine
            .handle_envelope(Envelope::new(
                "p2",
                "prompt.send",
                now_rfc3339(),
                json!({ "sessionId": "relay-1", "prompt": "Codex secret BETA-2" }),
            ))
            .await;
        wait_turn_done(&mut rx, "relay-1").await;

        // Switch codex -> grok (first visit: full handoff must include both agy and codex)
        engine
            .handle_envelope(Envelope::new(
                "sw2",
                "session.switch_provider",
                now_rfc3339(),
                json!({ "sessionId": "relay-1", "targetAgentId": "grok", "targetAgentName": "Grok" }),
            ))
            .await;
        engine
            .handle_envelope(Envelope::new(
                "p3",
                "prompt.send",
                now_rfc3339(),
                json!({ "sessionId": "relay-1", "prompt": "Grok secret GAMMA-3" }),
            ))
            .await;
        wait_turn_done(&mut rx, "relay-1").await;

        // Switch grok -> agy (return visit: native session/resume + DELTA handoff of codex & grok!)
        engine
            .handle_envelope(Envelope::new(
                "sw3",
                "session.switch_provider",
                now_rfc3339(),
                json!({ "sessionId": "relay-1", "targetAgentId": "agy", "targetAgentName": "Antigravity" }),
            ))
            .await;
        engine
            .handle_envelope(Envelope::new(
                "p4",
                "prompt.send",
                now_rfc3339(),
                json!({ "sessionId": "relay-1", "prompt": "What did Codex and Grok say?" }),
            ))
            .await;
        wait_turn_done(&mut rx, "relay-1").await;

        let recorded = prompts.lock().await.clone();
        assert_eq!(recorded.len(), 4);

        // Turn 1 (agy): clean prompt, no handoff wrapper
        assert_eq!(recorded[0].0, "agy");
        assert!(!recorded[0].1.contains("<polyglot_handoff_context>"));

        // Turn 2 (codex): full handoff with ALPHA-1 and Reply from agy
        assert_eq!(recorded[1].0, "codex");
        assert!(recorded[1].1.contains("## Previous Conversation Summary"));
        assert!(recorded[1].1.contains("Codeword ALPHA-1"));
        assert!(recorded[1].1.contains("Reply from agy"));

        // Turn 3 (grok): full handoff with both ALPHA-1 and BETA-2
        assert_eq!(recorded[2].0, "grok");
        assert!(recorded[2].1.contains("## Previous Conversation Summary"));
        assert!(recorded[2].1.contains("Codeword ALPHA-1"));
        assert!(recorded[2].1.contains("Codex secret BETA-2"));
        assert!(recorded[2].1.contains("Reply from codex"));

        // Turn 4 (agy return): resumed native agy session AND got DELTA-ONLY handoff
        // containing codex & grok turns WITHOUT duplicating ALPHA-1!
        let resumed = resumed_ids.lock().await.clone();
        assert_eq!(resumed.len(), 1);
        assert_eq!(resumed[0], ("agy".to_string(), "acp-agy-1".to_string()));
        assert_eq!(recorded[3].0, "agy");
        assert!(recorded[3]
            .1
            .contains("## Updates Since Your Last Turn (via Other Provider)"));
        assert!(recorded[3].1.contains("Codex secret BETA-2"));
        assert!(recorded[3].1.contains("Reply from codex"));
        assert!(recorded[3].1.contains("Grok secret GAMMA-3"));
        assert!(recorded[3].1.contains("Reply from grok"));
        assert!(!recorded[3].1.contains("Codeword ALPHA-1"));

        // Title set on Turn 1 by agy MUST NOT be clobbered by codex, grok, or returning agy!
        engine
            .handle_envelope(Envelope::new(
                "sub-final",
                "session.subscribe",
                now_rfc3339(),
                json!({ "sessionId": "relay-1" }),
            ))
            .await;
        let final_snap = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let ev = rx.recv().await.unwrap();
                if ev.message_type == "session.snapshot"
                    && ev.correlation_id.as_deref() == Some("sub-final")
                {
                    break ev;
                }
            }
        })
        .await
        .expect("final snapshot");
        assert_eq!(final_snap.payload["header"]["title"], "Auto Title from agy");
    }

    #[tokio::test]
    async fn provider_auth_logout_and_query_forward_env_overrides() {
        struct RecordingEnvFactory {
            recorded: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
        }

        impl AgentTransportFactory for RecordingEnvFactory {
            fn connect<'a>(
                &'a self,
                _manifest: &'a ProviderManifest,
                _working_dir: &'a str,
                env_overrides: &'a BTreeMap<String, String>,
            ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
                let recorded = Arc::clone(&self.recorded);
                let snapshot = env_overrides.clone();
                Box::pin(async move {
                    recorded.lock().await.push(snapshot);
                    let (client_read, mut server_write) = tokio::io::duplex(8192);
                    let (server_read, client_write) = tokio::io::duplex(8192);

                    tokio::spawn(async move {
                        let mut reader = BufReader::new(server_read);
                        let mut line = String::new();
                        while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                            let frame: JsonRpcFrame = match serde_json::from_str(line.trim()) {
                                Ok(f) => f,
                                Err(_) => {
                                    line.clear();
                                    continue;
                                }
                            };
                            line.clear();
                            let resp = match frame.method.as_deref() {
                                Some("initialize") => json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": { "auth": { "logout": true } },
                                        "agentInfo": { "name": "MockEnvAgent", "version": "1.0.0" }
                                    }
                                }),
                                Some("authenticate") | Some("logout") => json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": {}
                                }),
                                Some("_test/ping") => json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "pong": true }
                                }),
                                _ => continue,
                            };
                            if server_write
                                .write_all(format!("{resp}\n").as_bytes())
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    });

                    let (peer, events) = JsonRpcPeer::spawn(client_read, client_write);
                    Ok(ConnectedTransport {
                        peer,
                        events,
                        stderr: None,
                        child: None,
                    })
                })
            }
        }

        let yaml = include_str!("../../../spec/providers/antigravity.yaml");
        let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let engine = AcpdEngine::with_transport_factory(
            EngineConfig {
                node_id: "node-env-test".to_string(),
                node_name: "Env Test".to_string(),
                manifests: vec![manifest],
                ..Default::default()
            },
            Arc::new(RecordingEnvFactory {
                recorded: Arc::clone(&recorded),
            }),
        )
        .await
        .expect("engine");

        let mut rx = engine.subscribe_events();

        engine
            .handle_envelope(Envelope::new(
                "auth-1",
                "provider.auth",
                now_rfc3339(),
                json!({
                    "providerId": "agy",
                    "methodId": "api_key",
                    "envOverrides": { "GEMINI_API_KEY": "secret-auth" }
                }),
            ))
            .await;
        engine
            .handle_envelope(Envelope::new(
                "logout-1",
                "provider.logout",
                now_rfc3339(),
                json!({
                    "providerId": "agy",
                    "envOverrides": { "HOME": "/tmp/user-isolated-home" }
                }),
            ))
            .await;
        engine
            .handle_envelope(Envelope::new(
                "query-1",
                "provider.query",
                now_rfc3339(),
                json!({
                    "providerId": "agy",
                    "extensionMethods": ["_test/ping"],
                    "envOverrides": { "X_CUSTOM_TOKEN": "secret-query" }
                }),
            ))
            .await;

        let mut acks = BTreeMap::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while acks.len() < 3 && tokio::time::Instant::now() < deadline {
            if let Ok(Ok(ev)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
                if ev.message_type == "ack" {
                    if let Some(cid) = ev.correlation_id {
                        acks.insert(cid, ev.payload);
                    }
                }
            }
        }
        assert!(acks.contains_key("auth-1"));
        assert!(acks.contains_key("logout-1"));
        assert!(acks.contains_key("query-1"));

        let seen = recorded.lock().await.clone();
        assert_eq!(seen.len(), 3);
        assert_eq!(
            seen[0].get("GEMINI_API_KEY").map(String::as_str),
            Some("secret-auth")
        );
        assert_eq!(
            seen[1].get("HOME").map(String::as_str),
            Some("/tmp/user-isolated-home")
        );
        assert_eq!(
            seen[2].get("X_CUSTOM_TOKEN").map(String::as_str),
            Some("secret-query")
        );
    }

    #[tokio::test]
    async fn subscribe_up_to_date_reemits_pending_approvals_and_cancel_clears_them() {
        struct PendingApprovalMockFactory;

        impl AgentTransportFactory for PendingApprovalMockFactory {
            fn connect(
                &self,
                _manifest: &ProviderManifest,
                _workspace_path: &str,
                _env_overrides: &BTreeMap<String, String>,
            ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + '_>> {
                Box::pin(async {
                    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
                    let (client_read, client_write) = tokio::io::split(client_io);
                    let (server_read, mut server_write) = tokio::io::split(server_io);

                    tokio::spawn(async move {
                        let mut reader = BufReader::new(server_read);
                        let mut line = String::new();
                        while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                            let frame: JsonRpcFrame = match serde_json::from_str(line.trim()) {
                                Ok(f) => f,
                                Err(_) => {
                                    line.clear();
                                    continue;
                                }
                            };
                            line.clear();
                            match frame.method.as_deref() {
                                Some("initialize") => {
                                    let resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": frame.id,
                                        "result": {
                                            "protocolVersion": 1,
                                            "agentCapabilities": {},
                                            "agentInfo": { "name": "MockAgent", "version": "1.0.0" }
                                        }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{resp}\n").as_bytes())
                                        .await;
                                }
                                Some("session/new") => {
                                    let resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": frame.id,
                                        "result": { "sessionId": "acp-cancel-1" }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{resp}\n").as_bytes())
                                        .await;
                                }
                                Some("session/prompt") => {
                                    let perm = json!({
                                        "jsonrpc": "2.0",
                                        "id": 99,
                                        "method": "session/request_permission",
                                        "params": {
                                            "sessionId": "acp-cancel-1",
                                            "toolCall": { "toolCallId": "tc-push", "title": "git push", "kind": "execute" },
                                            "options": [
                                                { "optionId": "allow_once", "name": "Allow", "kind": "allow_once" }
                                            ]
                                        }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{perm}\n").as_bytes())
                                        .await;
                                    let _ = server_write.flush().await;

                                    let mut perm_reply = String::new();
                                    let _ = reader.read_line(&mut perm_reply).await;
                                    let reply_frame: JsonRpcFrame =
                                        serde_json::from_str(perm_reply.trim()).unwrap();
                                    assert_eq!(
                                        reply_frame.result.unwrap()["outcome"]["outcome"],
                                        "cancelled"
                                    );

                                    let done = json!({
                                        "jsonrpc": "2.0",
                                        "id": frame.id,
                                        "result": { "stopReason": "cancelled" }
                                    });
                                    let _ = server_write
                                        .write_all(format!("{done}\n").as_bytes())
                                        .await;
                                }
                                _ => {}
                            }
                            let _ = server_write.flush().await;
                        }
                    });

                    let (peer, events) = JsonRpcPeer::spawn(client_read, client_write);
                    Ok(ConnectedTransport {
                        peer,
                        events,
                        stderr: None,
                        child: None,
                    })
                })
            }
        }

        let yaml = include_str!("../../../spec/providers/antigravity.yaml");
        let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
        let engine = AcpdEngine::with_transport_factory(
            EngineConfig {
                node_id: "node-cancel-test".to_string(),
                node_name: "Cancel Test".to_string(),
                manifests: vec![manifest],
                ..Default::default()
            },
            Arc::new(PendingApprovalMockFactory),
        )
        .await
        .expect("engine");
        let mut rx = engine.subscribe_events();

        engine
            .handle_envelope(Envelope::new(
                "create-1",
                "session.create",
                now_rfc3339(),
                json!({ "agentId": "agy", "workspacePath": "/tmp/ws" }),
            ))
            .await;
        let session_id = loop {
            let ev = rx.recv().await.unwrap();
            if ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("create-1") {
                break ev.payload["session"]["id"].as_str().unwrap().to_string();
            }
        };

        engine
            .handle_envelope(Envelope::new(
                "prompt-1",
                "prompt.send",
                now_rfc3339(),
                json!({ "sessionId": session_id, "prompt": "Push changes" }),
            ))
            .await;

        let mut approval_id = String::new();
        let mut latest_seq = 0u64;
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Ok(ev) = rx.recv().await {
                if ev.message_type == "session.delta" {
                    if let Some(s) = ev.payload["seq"].as_u64() {
                        latest_seq = latest_seq.max(s);
                    }
                } else if ev.message_type == "approval.requested" {
                    approval_id = ev.payload["approvalId"].as_str().unwrap().to_string();
                    break;
                }
            }
        })
        .await
        .expect("approval requested");
        assert!(!approval_id.is_empty());

        // Drain any flushed status delta to capture current seq.
        let current_seq = {
            let map = engine.inner.sessions.lock().await;
            map.get(&session_id).unwrap().state.seq
        };
        let _ = latest_seq;

        // Re-subscribing with fromSeq == current_seq hits UpToDate AND must re-emit approval.requested.
        engine
            .handle_envelope(Envelope::new(
                "sub-uptodate",
                "session.subscribe",
                now_rfc3339(),
                json!({ "sessionId": session_id, "fromSeq": current_seq }),
            ))
            .await;

        let mut saw_uptodate = false;
        let mut saw_reemitted_approval = false;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !(saw_uptodate && saw_reemitted_approval) {
                let ev = rx.recv().await.unwrap();
                if ev.message_type == "ack"
                    && ev.correlation_id.as_deref() == Some("sub-uptodate")
                    && ev.payload["detail"] == "up_to_date"
                {
                    saw_uptodate = true;
                } else if ev.message_type == "approval.requested"
                    && ev.payload["approvalId"] == approval_id
                {
                    saw_reemitted_approval = true;
                }
            }
        })
        .await
        .expect("up_to_date + re-emitted approval.requested");

        // Cancelling the prompt must cancel the pending approval, emit approval.resolved,
        // and leave zero pending approvals in the engine.
        engine
            .handle_envelope(Envelope::new(
                "cancel-1",
                "prompt.cancel",
                now_rfc3339(),
                json!({ "sessionId": session_id }),
            ))
            .await;

        let mut saw_resolved = false;
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Ok(ev) = rx.recv().await {
                if ev.message_type == "approval.resolved"
                    && ev.payload["approvalId"] == approval_id
                    && ev.payload["outcome"]["kind"] == "permission_cancelled"
                {
                    saw_resolved = true;
                    break;
                }
            }
        })
        .await
        .expect("approval.resolved on prompt.cancel");
        assert!(saw_resolved);
        assert!(engine.pending_approvals_for(&session_id).await.is_empty());
    }

    #[test]
    fn remote_prompt_attachments_build_image_and_strip_base64_from_summary() {
        let raw = json!({
            "sessionId": "sess-img",
            "prompt": "Look at this screenshot",
            "attachments": [
                {
                    "id": "att_img_1",
                    "kind": "image",
                    "displayName": "image.png",
                    "mimeType": "image/png",
                    "byteSize": 1234,
                    "bytesBase64": "iVBORw0KGgoAAAANSUhEUg=="
                },
                {
                    "id": "att_q_1",
                    "kind": "quote",
                    "displayName": "Quote",
                    "sourceSessionId": "sess-img",
                    "sourceEntryId": "msg_1",
                    "turnIndex": 2,
                    "agentId": "agy",
                    "quotedText": "line 42"
                }
            ]
        });

        let req: PromptSendRequest =
            serde_json::from_value(raw).expect("deserialize PromptSendRequest with base64 image");
        assert!(req.blocks.is_empty());
        assert_eq!(req.attachments.len(), 2);

        let blocks = build_blocks_from_attachments(&req.prompt, &req.attachments);
        assert_eq!(blocks.len(), 2);
        match &blocks[0] {
            ContentBlock::Text { text } => {
                assert!(text.contains("<polyglot_quote session_id=\"sess-img\" entry_id=\"msg_1\" turn=\"2\" agent=\"agy\">"));
                assert!(text.contains("line 42"));
                assert!(text.ends_with("Look at this screenshot"));
            }
            other => panic!("expected Text block at index 0, got {other:?}"),
        }
        match &blocks[1] {
            ContentBlock::Image {
                data,
                mime_type,
                uri,
            } => {
                assert_eq!(data, "iVBORw0KGgoAAAANSUhEUg==");
                assert_eq!(mime_type, "image/png");
                assert_eq!(uri, &None);
            }
            other => panic!("expected Image block at index 1, got {other:?}"),
        }

        let summaries: Vec<PromptAttachmentSummary> = req
            .attachments
            .into_iter()
            .map(PromptAttachmentInput::into_summary)
            .collect();
        let serialized = serde_json::to_string(&summaries).expect("serialize summaries");
        assert!(!serialized.contains("iVBORw0KGgo"));
        assert!(!serialized.contains("bytesBase64"));
        assert_eq!(summaries[0].display_name, "image.png");
    }

    #[test]
    fn image_only_remote_prompt_strips_data_url_prefix_and_omits_empty_text() {
        let raw = json!({
            "sessionId": "sess-img-only",
            "prompt": "   ",
            "attachments": [
                {
                    "kind": "image",
                    "displayName": "shot.jpg",
                    "bytesBase64": "data:image/jpeg;base64,/9j/4AAQSkZJRg=="
                }
            ]
        });
        let req: PromptSendRequest = serde_json::from_value(raw).expect("deserialize");
        let blocks = build_blocks_from_attachments(&req.prompt, &req.attachments);
        assert_eq!(blocks.len(), 1);
        match &blocks[0] {
            ContentBlock::Image {
                data,
                mime_type,
                uri,
            } => {
                assert_eq!(data, "/9j/4AAQSkZJRg==");
                assert_eq!(mime_type, "image/jpeg");
                assert_eq!(uri, &None);
            }
            other => panic!("expected sole Image block, got {other:?}"),
        }
    }
}
