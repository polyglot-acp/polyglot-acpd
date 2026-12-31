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

mod approval;
mod branch;
mod child_completion;
mod connection;
mod hook;
mod inventory;
mod prompt;
mod provider;
mod reaper;
mod session;
#[cfg(test)]
mod tests;
mod transfer;

pub use reaper::{
    EngineResourceTelemetry, ReaperAction, ReaperInterventionRecord, ReaperSweepReport,
};
pub use session::SessionEntriesWindow;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::{broadcast, mpsc, oneshot, Mutex, Notify};
use tracing::debug;
use uuid::Uuid;

use crate::acp::{ContentBlock, InitializeResult, TokenUsage};
use crate::client::AcpClient;
use crate::coalescer::DeltaCoalescer;
use crate::config::{HostPolicy, RuntimeConfig};
use crate::error::{AcpdError, Result};
use crate::hub::{
    AckPayload, AgentDescriptor, ApprovalRequestedEvent, BranchDisposalReason, CompactionPolicy,
    Envelope, ErrorPayload, HookSubscription, HostTurnMeta, InboundCommand, InboundParseError,
    NodeKind, PlatformKind, ProjectRecord, PromptAttachmentSummary, ProtocolHookEvent,
    ProviderAffinityRecord, QueuedPromptRecord, SessionHeader, SteerPhase, TranscriptDeltaOp,
};
use crate::process::{ManagedChild, SpawnConfig};
use crate::provider::{load_providers_from_dir, ProviderManifest};
use crate::reducer::{telemetry::TurnTelemetryTracker, SessionState};
use crate::semantic::SemanticEventAggregator;
use crate::sync::{DeltaRingBuffer, IdempotencyWindow};
use crate::transfer::FileTransferManager;
use crate::transport::{JsonRpcPeer, PeerEvent, RequestResponder};
use crate::{now_rfc3339, DEFAULT_DELTA_COALESCE_WINDOW_MS};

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

/// Configuration for creating a stateless-disk [`AcpdEngine`] (`ADR 0003`).
#[derive(Clone)]
pub struct EngineConfig {
    /// Stable identifier of the host node advertising this runtime.
    pub node_id: String,
    /// Human-readable display name of the host node.
    pub node_name: String,
    /// Role kind advertised in `node.hello` (`AcpdDaemon` vs `DesktopHost`).
    pub node_kind: NodeKind,
    /// Optional directory containing YAML provider manifest definitions.
    pub providers_dir: Option<PathBuf>,
    /// Pre-loaded provider manifests taking precedence over `providers_dir`.
    pub manifests: Vec<ProviderManifest>,
    /// Delta coalescing window in milliseconds (clamped against `runtime.timeouts.min_coalesce_window_ms`).
    pub coalesce_window_ms: u32,
    /// Operational timeout budgets and structural safety limits (`AGENTS.md §3`).
    pub runtime: RuntimeConfig,
    /// Injectable host-application policy decoupling Polyglot-specific rules from `acpd-core` (`ADR 0003 §2`).
    pub host_policy: HostPolicy,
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
            runtime: RuntimeConfig::default(),
            host_policy: HostPolicy::polyglot(),
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct QueuedPrompt {
    pub(super) id: String,
    pub(super) prompt: String,
    pub(super) blocks: Vec<ContentBlock>,
    pub(super) attachments: Vec<PromptAttachmentSummary>,
    pub(super) invoked_skill_label: Option<String>,
    pub(super) compat_notice: Option<String>,
    pub(super) workflow_mode_name: Option<String>,
    pub(super) sender_device_name: Option<String>,
    pub(super) source_node_id: Option<String>,
    pub(super) source_session_id: Option<String>,
    pub(super) source_session_title: Option<String>,
    pub(super) delegation_depth: Option<u32>,
    pub(super) delegation_chain: Vec<String>,
    /// Optional per-turn override for `orchestration.child_completed` parent LLM auto-wakeup (`TD-002a`).
    pub(super) notify_parent_on_complete: Option<bool>,
    /// Optional unique per-dispatch ID echoed back on `orchestration.child_completed` for First-Wins dedup (`PLG-44`).
    pub(super) dispatch_id: Option<String>,
    /// Anti-loop marker set on synthetic parent wakeup turns generated from `orchestration.child_completed`.
    pub(super) is_child_completion_notification: bool,
    /// Marker set on internal silent continuations dispatched after Track 2 mid-turn
    /// auto-compaction so the interrupted turn's `active_turn_parent_target` is preserved intact.
    pub(super) is_compaction_auto_continue: bool,
    /// Transcript entry ID of the persisted [`TranscriptEntry::ChildCompletion`] paired with this
    /// wakeup turn, excluded from `ensure_connected` handoff summaries to prevent double-injection.
    pub(super) child_completion_entry_id: Option<String>,
    pub(super) config_overrides: BTreeMap<String, String>,
    pub(super) restore_config_after_turn: BTreeMap<String, String>,
    pub(super) created_at: String,
    /// When `true`, sends the prompt to the upstream ACP session without
    /// appending a synthetic `UserPrompt` bubble to the mainline transcript
    /// (used for deterministic mid-turn auto-compaction continuations).
    pub(super) suppress_user_entry: bool,
    /// Tracks whether the `before_prompt` lifecycle hook has already evaluated
    /// this item (prevents double-evaluation if Tier-1 steering falls back to
    /// `run_prompt_turn` or `steer_buffer`).
    pub(super) before_prompt_evaluated: bool,
    /// Optional host-maintenance turn metadata (`ADR 0019`) preserved while queued and stamped onto
    /// every entry produced when this turn executes.
    pub(super) turn_meta: Option<HostTurnMeta>,
}

impl QueuedPrompt {
    pub(super) fn to_record(&self) -> QueuedPromptRecord {
        let created_at_ms = chrono::DateTime::parse_from_rfc3339(&self.created_at)
            .ok()
            .and_then(|dt| u64::try_from(dt.timestamp_millis()).ok())
            .or_else(|| u64::try_from(chrono::Utc::now().timestamp_millis()).ok());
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
            config_overrides: self.config_overrides.clone(),
            restore_config_after_turn: self.restore_config_after_turn.clone(),
            created_at_ms,
            created_at: Some(self.created_at.clone()),
            is_child_completion_notification: self.is_child_completion_notification,
            turn_meta: self.turn_meta.clone(),
        }
    }

    pub(super) fn from_record(rec: QueuedPromptRecord) -> Self {
        let created_at = rec
            .created_at
            .or_else(|| {
                rec.created_at_ms.and_then(|ms| {
                    chrono::DateTime::from_timestamp_millis(ms as i64)
                        .map(|dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
                })
            })
            .unwrap_or_else(now_rfc3339);
        let is_child_notif = rec.is_child_completion_notification;
        Self {
            id: rec.id,
            prompt: rec.text,
            blocks: rec.blocks,
            attachments: rec.attachments,
            invoked_skill_label: None,
            compat_notice: None,
            workflow_mode_name: rec.workflow_mode_name,
            sender_device_name: rec.sender_device_name,
            source_node_id: None,
            source_session_id: rec.source_session_id,
            source_session_title: rec.source_session_title,
            delegation_depth: rec.delegation_depth,
            delegation_chain: rec.delegation_chain,
            notify_parent_on_complete: is_child_notif.then_some(false),
            dispatch_id: None,
            is_child_completion_notification: is_child_notif,
            is_compaction_auto_continue: false,
            child_completion_entry_id: None,
            config_overrides: rec.config_overrides,
            restore_config_after_turn: rec.restore_config_after_turn,
            created_at,
            suppress_user_entry: is_child_notif,
            before_prompt_evaluated: false,
            turn_meta: rec.turn_meta.map(|m| m.sanitize_bounds()),
        }
    }

    /// Builds a deterministic internal continuation prompt dispatched on the same
    /// ACP session immediately after Track 2 mid-turn tool-boundary auto-compaction.
    pub(super) fn auto_continue_after_compaction() -> Self {
        Self {
            id: format!("q_compact_cont_{}", uuid::Uuid::new_v4().simple()),
            prompt: "Context was automatically compacted at a tool boundary while working on the previous request. Continue the remaining work directly from the compacted summary without repeating already-completed tool actions.".to_string(),
            blocks: Vec::new(),
            attachments: Vec::new(),
            invoked_skill_label: None,
            compat_notice: None,
            workflow_mode_name: None,
            sender_device_name: None,
            source_node_id: None,
            source_session_id: None,
            source_session_title: None,
            delegation_depth: None,
            delegation_chain: Vec::new(),
            notify_parent_on_complete: None,
            dispatch_id: None,
            is_child_completion_notification: false,
            is_compaction_auto_continue: true,
            child_completion_entry_id: None,
            config_overrides: BTreeMap::new(),
            restore_config_after_turn: BTreeMap::new(),
            created_at: now_rfc3339(),
            suppress_user_entry: true,
            before_prompt_evaluated: true,
            turn_meta: None,
        }
    }

    /// Builds a deterministic internal continuation prompt dispatched on the same
    /// ACP session when Track 2 mid-turn auto-compaction fails (fail-open recovery)
    /// so the interrupted user turn still completes instead of dying silently.
    pub(super) fn auto_continue_after_compaction_failure() -> Self {
        Self {
            id: format!("q_compact_failopen_{}", uuid::Uuid::new_v4().simple()),
            prompt: "Automatic context compaction at a tool boundary did not complete while working on the previous request. Continue the remaining work directly without repeating already-completed tool actions.".to_string(),
            ..Self::auto_continue_after_compaction()
        }
    }
}

/// Maximum consecutive Track 2 mid-turn auto-compaction + auto-continue passes
/// allowed within a single user prompt without fresh user input or context shrinkage.
pub(super) const MAX_MID_TURN_AUTO_COMPACT_STREAK: u8 = 3;

/// Out-of-band interrupt signal delivered to an active `execute_session_compaction` task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CompactionInterrupt {
    UserCancelled,
    ForceSteer,
    PeerClosed,
    Disconnected,
}

/// Resolved parent routing target for an active child session turn (`TD-002a`).
///
/// Origin: `acpd-core::runtime` (`TD-002a` async child completion delivery).
/// Invariant: Atomically `.take()`n on terminal turn settlement so each child turn emits
/// at most one `orchestration.child_completed` push event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ActiveChildParentTarget {
    pub(super) parent_node_id: Option<String>,
    pub(super) parent_session_id: String,
    pub(super) notify_parent_on_complete: bool,
    pub(super) dispatch_id: Option<String>,
    /// Mainline non-host `UserPrompt` count captured at turn reservation time; if settlement
    /// occurs before this turn appends its own `UserPrompt`, `child_turn_index` is omitted (`PLG-44`).
    pub(super) base_turn_count: u32,
}

/// Out-of-band interrupt signal delivered to an active `run_prompt_turn` task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TurnInterrupt {
    UserCancelled,
    ForceSteer,
    PeerClosed,
    Disconnected,
}

/// Deferred compaction scheduled mid-turn to fire at the next `ToolBoundaryReached`
/// (or immediately when no foreground tools are executing).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PendingBoundaryCompaction {
    pub(super) instructions: Option<String>,
    pub(super) trigger: crate::acp::CompactionTrigger,
    pub(super) auto_continue: bool,
    pub(super) cancelling: bool,
}

pub(super) enum ApprovalResponderKind {
    Permission,
    Elicitation,
    GrokAskUser { question_keys: Vec<String> },
}

pub(super) struct PendingApprovalEntry {
    pub(super) event: ApprovalRequestedEvent,
    pub(super) responder: RequestResponder,
    pub(super) kind: ApprovalResponderKind,
}

/// Shared sink map routing `session/update` text chunks from temporary `session/fork`
/// summarization sessions away from the parent branch transcript (`#12`).
pub(super) type ForkTextSinks =
    Arc<std::sync::Mutex<HashMap<String, mpsc::UnboundedSender<String>>>>;

/// Per-branch runtime telemetry and config metadata retained across follow-up turns (`ADR 0007 v2 #12/#13`).
#[derive(Debug, Clone, Default)]
pub(super) struct BranchRuntimeMeta {
    /// Per-target ACP `configOptions` overrides (e.g. `model`, `thought_level`) reapplied on cold reconnect.
    pub(super) config_overrides: BTreeMap<String, String>,
    /// Resolved upstream model ID stamped onto branch transcript entries.
    pub(super) model_id: Option<String>,
    /// Human-readable model label stamped onto branch transcript entries.
    pub(super) model_label: Option<String>,
    /// Most recent per-step token usage buffered before turn completion.
    pub(super) last_turn_usage: Option<TokenUsage>,
}

/// Live subprocess + typed ACP client handle bound to either mainline or a side branch (`ADR 0003`).
pub(super) struct LiveAgentHandle {
    /// Typed JSON-RPC client speaking ACP v1 to the provider process.
    pub(super) client: AcpClient,
    /// Negotiated `initialize` capability response governing `resume`/`fork`/`close`/`delete`.
    #[allow(dead_code)]
    pub(super) init_result: InitializeResult,
    /// Owned OS child process tree (`None` for in-memory test transports).
    pub(super) child: Option<ManagedChild>,
    /// Routing table isolating Path A temporary `session/fork` summary chunks from parent transcript.
    pub(super) fork_sinks: ForkTextSinks,
}

pub(super) struct ManagedSession {
    pub(super) state: SessionState,
    pub(super) live: Option<LiveAgentHandle>,
    /// Monotonic counter issuing a unique ID for each mainline transport connection.
    pub(super) next_conn_id: u64,
    /// ID of the currently authoritative mainline transport connection (`None` when detached).
    /// Guards `spawn_peer_event_pump` against stale `PeerEvent`s from superseded connections.
    pub(super) active_conn_id: Option<u64>,
    /// Dedicated per-side-branch live ACP handles keyed by `branch_id` (ADR 0007 M2).
    pub(super) live_branches: HashMap<String, LiveAgentHandle>,
    /// Branch IDs currently executing an in-flight ACP `session/prompt` turn (used for
    /// per-branch serialization and deferred upstream disposal on mid-turn `polyglot_branch_return`).
    pub(super) active_branch_turns: HashSet<String>,
    /// Terminal disposal requests deferred until the target branch's active turn finishes.
    pub(super) pending_branch_disposals: HashMap<String, BranchDisposalReason>,
    /// Branch IDs explicitly cancelled via `session.branch.cancel` so the in-flight runner
    /// suppresses spurious `"Branch turn error"` notes.
    pub(super) cancelled_branches: HashSet<String>,
    /// Per-branch runtime telemetry & config override state (`#12`, `#13`).
    pub(super) branch_runtime: HashMap<String, BranchRuntimeMeta>,
    /// Last active mainline entry ID already delivered to the currently live mainline ACP handle.
    pub(super) live_synced_up_to_entry_id: Option<String>,
    /// Mainline entry IDs (e.g. broadcast prompts or landed branch summaries) appended while a
    /// mainline turn was already in flight and therefore unseen by the live/resumed mainline session.
    pub(super) unseen_mainline_entry_ids: Vec<String>,
    pub(super) coalescer: DeltaCoalescer,
    pub(super) delta_ring: DeltaRingBuffer,
    pub(super) idempotency: IdempotencyWindow,
    pub(super) provider_affinities: BTreeMap<String, ProviderAffinityRecord>,
    pub(super) mcp_servers: Vec<Value>,
    pub(super) system_prompt: Option<Value>,
    pub(super) env_overrides: BTreeMap<String, String>,
    pub(super) bypass_permissions: bool,
    pub(super) preferred_model_id: Option<String>,
    pub(super) preferred_thought_level: Option<String>,
    pub(super) preferred_mode_id: Option<String>,
    pub(super) queued_prompts: VecDeque<QueuedPrompt>,
    pub(super) is_queue_paused: bool,
    pub(super) queue_pause_reason: Option<String>,
    /// Dedicated mid-turn steer buffer (strictly separate from FIFO `queued_prompts`, ADR-0002).
    pub(super) steer_buffer: VecDeque<QueuedPrompt>,
    pub(super) steer_phase: SteerPhase,
    /// Synchronous L1 -> L2 semantic event aggregator (`tool.*`, `background.*`).
    pub(super) semantic: SemanticEventAggregator,
    /// Monotonic generation incremented each time a foreground turn starts or is externally settled.
    pub(super) active_turn_gen: u64,
    /// Set by `prompt.cancel` when a turn has reserved status (`Running`/`Connecting`) while an
    /// async `before_prompt` hook is still awaiting, preventing `FailOpen` hooks from resurrecting
    /// the cancelled turn.
    pub(super) cancel_before_turn_start: bool,
    /// Monotonic tick incremented on every inbound L1 update to debounce background-wait yields.
    pub(super) last_update_tick: u64,
    /// Oneshot fired when L2 confirms the foreground turn yielded to detached background waiting.
    pub(super) foreground_yield_tx: Option<oneshot::Sender<()>>,
    /// Turn generation of a lingering `session/prompt` RPC waiting solely on background tasks.
    pub(super) detached_bg_wait_gen: Option<u64>,
    /// Most recent per-step `turnUsage` observed in `usage_update` (used on soft background yield).
    pub(super) last_step_turn_usage: Option<TokenUsage>,
    /// Config updates requested while a turn is busy, deferred safely to turn boundaries.
    pub(super) deferred_config_updates: BTreeMap<String, String>,
    pub(super) pending_handoff_context: Option<String>,
    pub(super) hydrated_fallback_summary: Option<String>,
    pub(super) replaying_load: bool,
    pub(super) subscribers: u32,
    /// Active dual-track auto-compaction policy for this session (`ADR 0004`).
    pub(super) compaction_policy: CompactionPolicy,
    /// Segment-level generation stopwatch computing TTFT, live TPS, and settled TPS (`ADR 0004`).
    pub(super) telemetry: TurnTelemetryTracker,
    /// Guard preventing concurrent manual/automatic compaction passes on this session.
    pub(super) compacting: bool,
    /// Runtime-owned flag distinguishing a pre-reserved compaction (not yet entered
    /// `execute_session_compaction`) from an actively executing compaction pass. Unlike
    /// `state.usage.compaction_in_progress`, this is NEVER cleared by inbound upstream
    /// `CompactionUpdate` notifications before the RPC/prompt finishes settling.
    pub(super) compaction_started: bool,
    /// Monotonic generation counter for engine-owned `execute_session_compaction` passes.
    pub(super) compaction_gen: u64,
    /// Active engine-owned compaction pass generation (`Some` while `execute_session_compaction` owns teardown).
    pub(super) active_compaction_gen: Option<u64>,
    /// Out-of-band interrupt channel allowing `prompt.cancel`, `force_interrupt`, `PeerEvent::Closed`,
    /// or `session.disconnect` to break out of a hung compaction RPC in bounded time.
    pub(super) active_compaction_cancel: Option<oneshot::Sender<CompactionInterrupt>>,
    /// Synchronous interrupt latch recorded under the `sessions` lock when `prompt.cancel`,
    /// `session.background_task.cancel`, or `force_interrupt` Steer interrupts an in-flight
    /// compaction pass, closing the race where upstream settles `session/compact` (with `Ok`
    /// or `-32800`) during `client.cancel().await` before `active_compaction_cancel` fires.
    pub(super) compaction_interrupted: Option<CompactionInterrupt>,
    /// Out-of-band interrupt channel allowing `prompt.cancel`, `force_interrupt`, `PeerEvent::Closed`,
    /// or `session.disconnect` to break out of a hung foreground prompt turn in bounded time.
    pub(super) active_turn_cancel: Option<oneshot::Sender<TurnInterrupt>>,
    /// Captures streamed `agent_message_chunk` text emitted during a `/compact` prompt fallback
    /// so it populates the compaction milestone summary instead of leaking an orphan mainline message.
    pub(super) compaction_summary_buf: String,
    /// Pre-compaction `context_used` baseline captured at compaction start so inflated
    /// summarization-turn `usage_update` frames do not overwrite live occupancy upward.
    pub(super) compaction_tokens_before: Option<u64>,
    /// Context token count at the last auto-compaction trigger (anti-loop guard).
    pub(super) last_auto_compacted_context_used: Option<u64>,
    /// Session-scoped circuit-breaker tripped when an `Auto` compaction settles as `Failed`,
    /// suppressing subsequent mid-turn and post-turn automatic compaction triggers until a
    /// compaction succeeds, `compaction_policy` is explicitly updated, or the session resets.
    pub(super) auto_compact_halted: bool,
    /// Upstream-advertised effective compaction ceiling, if provided via `usage_update` metadata.
    pub(super) upstream_effective_compact_limit: Option<u64>,
    /// Pending mid-turn compaction awaiting `ToolBoundaryReached` or `session/cancel` settlement.
    pub(super) pending_compaction: Option<PendingBoundaryCompaction>,
    /// `true` when the active live connection was spawned with the provider's native
    /// `auto_compact_env_var` injected for the current `compaction_policy` (Track 1 active).
    pub(super) native_auto_compact_env_injected: bool,
    /// Consecutive Track 2 mid-turn auto-compact + auto-continue count (anti-loop guard).
    pub(super) mid_turn_auto_compact_streak: u8,
    /// Opt-in protocol-boundary blocking hook subscriptions for this session (`ADR 0008`).
    pub(super) hook_subscriptions: Vec<HookSubscription>,
    /// Owning node ID of `state.header.parent_session_id` for cross-node completion routing (`TD-002a`).
    pub(super) parent_node_id: Option<String>,
    /// Session-level opt-in authorizing parent LLM auto-wakeup on `orchestration.child_completed` (`TD-002a`).
    /// Defaults to `false`.
    pub(super) notify_parent_on_complete: bool,
    /// Resolved parent target for the currently executing child turn, atomically taken on settlement.
    pub(super) active_turn_parent_target: Option<ActiveChildParentTarget>,
    /// Bounded caller-side First-Wins `dispatchId` + monotonic child-turn watermark dedup gate (`PLG-44`).
    pub(super) wakeup_gate: child_completion::ParentWakeupGate,
    /// Monotonic Tokio instant of the most recent turn, delta, or control activity (`ADR 0006`).
    pub(super) last_activity_at: tokio::time::Instant,
}

impl ManagedSession {
    pub(super) fn new(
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
            next_conn_id: 0,
            active_conn_id: None,
            live_branches: HashMap::new(),
            active_branch_turns: HashSet::new(),
            pending_branch_disposals: HashMap::new(),
            cancelled_branches: HashSet::new(),
            branch_runtime: HashMap::new(),
            live_synced_up_to_entry_id: None,
            unseen_mainline_entry_ids: Vec::new(),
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
            steer_buffer: VecDeque::new(),
            steer_phase: SteerPhase::Idle,
            semantic: SemanticEventAggregator::default(),
            active_turn_gen: 0,
            cancel_before_turn_start: false,
            last_update_tick: 0,
            foreground_yield_tx: None,
            detached_bg_wait_gen: None,
            last_step_turn_usage: None,
            deferred_config_updates: BTreeMap::new(),
            pending_handoff_context: None,
            hydrated_fallback_summary: None,
            replaying_load: false,
            subscribers: 0,
            compaction_policy: CompactionPolicy::default(),
            telemetry: TurnTelemetryTracker::default(),
            compacting: false,
            compaction_started: false,
            compaction_gen: 0,
            active_compaction_gen: None,
            active_compaction_cancel: None,
            compaction_interrupted: None,
            active_turn_cancel: None,
            compaction_summary_buf: String::new(),
            compaction_tokens_before: None,
            last_auto_compacted_context_used: None,
            auto_compact_halted: false,
            upstream_effective_compact_limit: None,
            pending_compaction: None,
            native_auto_compact_env_injected: false,
            mid_turn_auto_compact_streak: 0,
            hook_subscriptions: Vec::new(),
            parent_node_id: None,
            notify_parent_on_complete: false,
            active_turn_parent_target: None,
            wakeup_gate: child_completion::ParentWakeupGate::default(),
            last_activity_at: tokio::time::Instant::now(),
        }
    }

    /// Refreshes the session's monotonic activity timestamp for backstop idle reaping (`ADR 0006`).
    pub(super) fn touch_activity(&mut self) {
        self.last_activity_at = tokio::time::Instant::now();
    }

    pub(super) fn hook_subscription_for(
        &self,
        event: ProtocolHookEvent,
    ) -> Option<HookSubscription> {
        self.hook_subscriptions
            .iter()
            .find(|sub| sub.event == event)
            .cloned()
    }

    pub(super) fn queue_records(&self) -> Vec<QueuedPromptRecord> {
        self.queued_prompts
            .iter()
            .map(QueuedPrompt::to_record)
            .collect()
    }

    pub(super) fn queue_replace_op(&self) -> TranscriptDeltaOp {
        TranscriptDeltaOp::QueueReplace {
            queued_prompts: self.queue_records(),
            is_paused: self.is_queue_paused,
            pause_reason: self.queue_pause_reason.clone(),
        }
    }

    pub(super) fn steer_buffer_records(&self) -> Vec<QueuedPromptRecord> {
        self.steer_buffer
            .iter()
            .map(QueuedPrompt::to_record)
            .collect()
    }

    pub(super) fn steer_state_update_op(&self) -> TranscriptDeltaOp {
        TranscriptDeltaOp::SteerStateUpdate {
            phase: self.steer_phase,
            buffered_prompts: self.steer_buffer_records(),
        }
    }

    pub(super) fn background_tasks_replace_op(&self) -> TranscriptDeltaOp {
        TranscriptDeltaOp::BackgroundTasksReplace {
            tasks: self.semantic.background_tasks_snapshot(),
        }
    }

    pub(super) fn affinities_replace_op(&self) -> TranscriptDeltaOp {
        TranscriptDeltaOp::AffinitiesReplace {
            provider_affinities: self.provider_affinities.clone(),
            acp_session_id: self.state.acp_session_id.clone(),
        }
    }

    /// Detaches the active mainline ACP handle and invalidates `active_conn_id` so delayed
    /// `PeerEvent` notifications or EOF (`PeerEvent::Closed`) from the superseded transport
    /// cannot clobber a newer connection or active steer buffer. Also settles any foreground
    /// tools and running background tasks tracked by `SemanticEventAggregator` since killing
    /// the detached handle suppresses `PeerEvent::Closed`.
    pub(super) fn detach_live(&mut self) -> Option<LiveAgentHandle> {
        self.active_conn_id = None;
        self.replaying_load = false;
        self.live_synced_up_to_entry_id = None;
        self.state.header.is_connected = false;
        let _ = self.semantic.on_agent_disconnected();
        self.live.take()
    }
}

pub(super) struct EngineInner {
    pub(super) config: EngineConfig,
    pub(super) started_at: Instant,
    pub(super) manifests: Mutex<Vec<ProviderManifest>>,
    pub(super) agents: Mutex<Vec<AgentDescriptor>>,
    pub(super) agents_dirty: AtomicBool,
    pub(super) transport_factory: Arc<dyn AgentTransportFactory>,
    pub(super) outbound_tx: broadcast::Sender<Envelope>,
    pub(super) projects: Mutex<Vec<ProjectRecord>>,
    pub(super) sessions: Mutex<HashMap<String, ManagedSession>>,
    pub(super) approvals: Mutex<HashMap<String, PendingApprovalEntry>>,
    pub(in crate::runtime) pending_hooks: Mutex<HashMap<String, hook::PendingHookEntry>>,
    pub(super) auth_cancels: Mutex<HashMap<String, oneshot::Sender<()>>>,
    pub(super) transfers: FileTransferManager,
    pub(in crate::runtime) reaper: Mutex<reaper::ReaperState>,
    pub(super) shutdown_tx: tokio::sync::watch::Sender<bool>,
    pub(super) in_flight_teardowns: AtomicUsize,
    pub(super) teardowns_drained: Notify,
    pub(super) flush_notify: Arc<Notify>,
    pub(super) flush_pending: AtomicBool,
    pub(super) summary_fork_timeout_ms: AtomicU64,
    pub(super) summary_ephemeral_timeout_ms: AtomicU64,
}

impl Drop for EngineInner {
    fn drop(&mut self) {
        self.flush_notify.notify_one();
        let _ = self.shutdown_tx.send(true);
    }
}

/// RAII token tracking an in-flight child process-tree teardown that has already been detached
/// from `EngineInner.sessions`, so [`AcpdEngine::shutdown`] waits for it to finish before
/// returning and tearing down the host Tokio runtime.
pub(super) struct InFlightTeardownGuard {
    inner: Arc<EngineInner>,
}

impl Drop for InFlightTeardownGuard {
    fn drop(&mut self) {
        if self
            .inner
            .in_flight_teardowns
            .fetch_sub(1, Ordering::AcqRel)
            == 1
        {
            self.inner.teardowns_drained.notify_waiters();
        }
    }
}

/// Detached live agent handles paired with their already-registered [`InFlightTeardownGuard`].
/// Construct while still holding `sessions` via [`AcpdEngine::track_detached_live`] or
/// [`AcpdEngine::track_detached_handles`], then await [`Self::finish`] after dropping the lock.
pub(super) struct DetachedTeardown {
    handles: Vec<LiveAgentHandle>,
    _guard: Option<InFlightTeardownGuard>,
}

impl DetachedTeardown {
    pub(super) fn empty() -> Self {
        Self {
            handles: Vec::new(),
            _guard: None,
        }
    }

    pub(super) async fn finish(self) {
        AcpdEngine::finish_teardown_handles(self.handles, self._guard).await;
    }
}

/// Unified stateless-disk Rust ACP Engine speaking Polyglot Node/Hub Protocol v1.
#[derive(Clone)]
pub struct AcpdEngine {
    pub(super) inner: Arc<EngineInner>,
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

        let agents = inventory::probe_agents(&manifests);
        let outbound_capacity = config.runtime.limits.outbound_channel_capacity.max(1);
        let (outbound_tx, _) = broadcast::channel(outbound_capacity);
        let flush_notify = Arc::new(Notify::new());
        let (shutdown_tx, _) = tokio::sync::watch::channel(false);
        let transfers = FileTransferManager::for_node(&config.node_id);
        let summary_fork_timeout_ms = config.runtime.timeouts.summary_fork.as_millis() as u64;
        let summary_ephemeral_timeout_ms =
            config.runtime.timeouts.summary_ephemeral.as_millis() as u64;
        let min_coalesce_ms = config.runtime.timeouts.min_coalesce_window_ms.max(1);
        let reaper_cfg = config.runtime.idle_reaper.clone();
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
                pending_hooks: Mutex::new(HashMap::new()),
                auth_cancels: Mutex::new(HashMap::new()),
                transfers,
                reaper: Mutex::new(reaper::ReaperState::default()),
                shutdown_tx: shutdown_tx.clone(),
                in_flight_teardowns: AtomicUsize::new(0),
                teardowns_drained: Notify::new(),
                flush_notify: Arc::clone(&flush_notify),
                flush_pending: AtomicBool::new(false),
                summary_fork_timeout_ms: AtomicU64::new(summary_fork_timeout_ms),
                summary_ephemeral_timeout_ms: AtomicU64::new(summary_ephemeral_timeout_ms),
            }),
        };

        // Diagnostic safety-net backstop idle reaper + hourly transfer staging GC (`ADR 0006`):
        // holds only a `Weak<EngineInner>` and exits immediately when `EngineInner` drops or
        // `shutdown()` sets the sticky `shutdown_tx` watch channel to `true`.
        if reaper_cfg.enabled
            && !reaper_cfg.sweep_interval.is_zero()
            && (!reaper_cfg.idle_disconnect_ttl.is_zero() || !reaper_cfg.idle_evict_ttl.is_zero())
        {
            let weak_reaper_inner = Arc::downgrade(&engine.inner);
            let sweep_interval = reaper_cfg.sweep_interval;
            let mut shutdown_rx = shutdown_tx.subscribe();
            tokio::spawn(async move {
                const TRANSFER_PRUNE_INTERVAL: Duration = Duration::from_secs(60 * 60);
                // Run one initial off-executor staging prune at startup, then hourly.
                if let Some(inner) = weak_reaper_inner.upgrade() {
                    let inner_prune = Arc::clone(&inner);
                    let _ = tokio::task::spawn_blocking(move || {
                        inner_prune.transfers.prune_stale_entries_now();
                    })
                    .await;
                }
                if *shutdown_rx.borrow() {
                    return;
                }
                let mut last_transfer_prune = tokio::time::Instant::now();
                loop {
                    tokio::select! {
                        _ = shutdown_rx.changed() => {
                            if *shutdown_rx.borrow() {
                                break;
                            }
                        }
                        _ = tokio::time::sleep(sweep_interval) => {}
                    }
                    if *shutdown_rx.borrow() {
                        break;
                    }
                    let Some(inner) = weak_reaper_inner.upgrade() else {
                        break;
                    };
                    if last_transfer_prune.elapsed() >= TRANSFER_PRUNE_INTERVAL {
                        last_transfer_prune = tokio::time::Instant::now();
                        let inner_prune = Arc::clone(&inner);
                        let _ = tokio::task::spawn_blocking(move || {
                            inner_prune.transfers.prune_stale_entries_now();
                        })
                        .await;
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    let sweeper = AcpdEngine { inner };
                    let _ = sweeper.reap_idle_once().await;
                }
            });
        }

        // Event-driven coalescer flusher: parks with 0 Hz wakeups while idle,
        // wakes immediately when deltas buffer, and drains at `window_ms` until quiet.
        let weak_inner = Arc::downgrade(&engine.inner);
        let window = Duration::from_millis(
            engine.inner.config.coalesce_window_ms.max(min_coalesce_ms) as u64,
        );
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

    /// Handles an incoming Polyglot Node/Hub Protocol v1 [`Envelope`] and emits any correlated
    /// replies, snapshots, deltas, or inventory broadcasts to subscribers.
    pub async fn handle_envelope(&self, env: Envelope) {
        let corr_id = env
            .correlation_id
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| env.id.clone());

        let command = match InboundCommand::parse(&env.message_type, env.payload) {
            Ok(cmd) => cmd,
            Err(InboundParseError::Ignored) => return,
            Err(InboundParseError::InvalidPayload(err)) => {
                self.emit_error(corr_id, "invalid_payload", err.to_string());
                return;
            }
            Err(InboundParseError::UnsupportedInHeadlessAcpd(msg_type)) => {
                self.emit_error(
                    corr_id,
                    "unsupported_in_headless_acpd",
                    format!("headless acpd does not implement desktop host RPC \"{msg_type}\""),
                );
                return;
            }
            Err(InboundParseError::UnsupportedType(other)) => {
                self.emit_error(
                    corr_id,
                    "unsupported_type",
                    format!("acpd does not handle message type \"{other}\""),
                );
                return;
            }
        };

        // Central default-deny session-exclusive compaction gate (`ADR 0004 v2`):
        // rejects any non-whitelisted session-mutating command while that session is compacting.
        if let crate::protocol::CompactionLockPolicy::RequireNotCompacting {
            session_id,
            error_code,
        } = command.compaction_lock_policy()
        {
            let is_compacting = {
                let map = self.inner.sessions.lock().await;
                map.get(session_id).is_some_and(|s| s.compacting)
            };
            if is_compacting {
                let msg = if error_code == "already_compacting" {
                    "session compaction is already in progress".to_string()
                } else {
                    format!(
                        "cannot execute \"{}\" while session compaction is in progress",
                        env.message_type
                    )
                };
                self.emit_error(corr_id, error_code, msg);
                return;
            }
        }

        match command {
            InboundCommand::ProjectsList => self.handle_projects_list(corr_id).await,
            InboundCommand::ProjectsAdd(req) => self.handle_projects_add(corr_id, req).await,
            InboundCommand::ProjectsUpdate(req) => self.handle_projects_update(corr_id, req).await,
            InboundCommand::ProjectsRemove(req) => self.handle_projects_remove(corr_id, req).await,
            InboundCommand::SessionList => self.handle_session_list(corr_id).await,
            InboundCommand::SessionCreate(req) => self.handle_session_create(corr_id, req).await,
            InboundCommand::SessionHydrate(req) => self.handle_session_hydrate(corr_id, *req).await,
            InboundCommand::SessionUpdate(req) => self.handle_session_update(corr_id, req).await,
            InboundCommand::SessionDelete(req) => self.handle_session_delete(corr_id, req).await,
            InboundCommand::SessionDisconnect(req) => {
                self.handle_session_disconnect(corr_id, req).await
            }
            InboundCommand::SessionFork(req) => self.handle_session_fork(corr_id, req).await,
            InboundCommand::SessionSwitchProvider(req) => {
                self.handle_session_switch_provider(corr_id, req).await
            }
            InboundCommand::SessionCompact(req) => self.handle_session_compact(corr_id, req).await,
            InboundCommand::SessionGoalControl(req) => {
                self.handle_session_goal_control(corr_id, req).await
            }
            InboundCommand::SessionMainlineReset(req) => {
                self.handle_session_mainline_reset(corr_id, req).await
            }
            InboundCommand::SessionMainlineUndoReset(req) => {
                self.handle_session_mainline_undo_reset(corr_id, req).await
            }
            InboundCommand::SessionBranchDispose(req) => {
                self.handle_session_branch_dispose(corr_id, req).await
            }
            InboundCommand::SessionBranchBroadcast(req) => {
                self.handle_session_branch_broadcast(corr_id, req).await
            }
            InboundCommand::SessionBranchFork(req) => {
                self.handle_session_branch_fork(corr_id, req).await
            }
            InboundCommand::SessionBranchLand(req) => {
                self.handle_session_branch_land(corr_id, req).await
            }
            InboundCommand::SessionBranchLandBatch(req) => {
                self.handle_session_branch_land_batch(corr_id, req).await
            }
            InboundCommand::SessionBranchCancel(req) => {
                self.handle_session_branch_cancel(corr_id, req).await
            }
            InboundCommand::SessionBranchPrune(req) => {
                self.handle_session_branch_prune(corr_id, req).await
            }
            InboundCommand::SessionBranchPeek(req) => {
                self.handle_session_branch_peek(corr_id, req).await
            }
            InboundCommand::SessionBranchSend(req) => {
                self.handle_session_branch_send(corr_id, req).await
            }
            InboundCommand::SessionBranchUpdate(req) => {
                self.handle_session_branch_update(corr_id, req).await
            }
            InboundCommand::SessionBranchRestore(req) => {
                self.handle_session_branch_restore(corr_id, req).await
            }
            InboundCommand::SessionEntryAppend(req) => {
                self.handle_session_entry_append(corr_id, req).await
            }
            InboundCommand::SessionDiffsRead(req) => {
                self.handle_session_diffs_read(corr_id, req).await
            }
            InboundCommand::SessionSubscribe(req) => {
                self.handle_session_subscribe(corr_id, req).await
            }
            InboundCommand::SessionUnsubscribe(req) => self.handle_session_unsubscribe(req).await,
            InboundCommand::SessionConfigSet(req) => {
                self.handle_session_config_set(corr_id, req).await
            }
            InboundCommand::SessionSearch(req) => {
                self.handle_session_search_in_memory(corr_id, req).await
            }
            InboundCommand::PromptSend(req) => self.handle_prompt_send(corr_id, req).await,
            InboundCommand::PromptCancel(req) => self.handle_prompt_cancel(corr_id, req).await,
            InboundCommand::SessionBackgroundTaskCancel(req) => {
                self.handle_session_background_task_cancel(corr_id, req)
                    .await
            }
            InboundCommand::PromptQueueControl(req) => {
                self.handle_prompt_queue_control(corr_id, req).await
            }
            InboundCommand::ApprovalDecide(req) => self.handle_approval_decide(corr_id, req).await,
            InboundCommand::HostHookResult(req) => self.handle_host_hook_result(corr_id, req).await,
            InboundCommand::SendToSession(req) => self.handle_send_to_session(corr_id, req).await,
            InboundCommand::ChildCompleted(ev) => self.handle_child_completed(ev).await,
            InboundCommand::OrchestrationWakeupControl(req) => {
                self.handle_orchestration_wakeup_control(corr_id, req).await
            }
            InboundCommand::ProvidersUpsert(req) => self.handle_provider_upsert(corr_id, req).await,
            InboundCommand::ProvidersRemove(req) => self.handle_provider_remove(corr_id, req).await,
            InboundCommand::ProviderProbe(req) => {
                let engine = self.clone();
                tokio::spawn(async move {
                    engine.handle_provider_probe(corr_id, req).await;
                });
            }
            InboundCommand::ProviderAuth(req) => {
                let engine = self.clone();
                tokio::spawn(async move {
                    engine.handle_provider_auth(corr_id, req).await;
                });
            }
            InboundCommand::ProviderAuthCancel(req) => {
                self.handle_provider_auth_cancel(corr_id, req).await
            }
            InboundCommand::ProviderLogout(req) => {
                let engine = self.clone();
                tokio::spawn(async move {
                    engine.handle_provider_logout(corr_id, req).await;
                });
            }
            InboundCommand::ProviderQuery(req) => {
                let engine = self.clone();
                tokio::spawn(async move {
                    engine.handle_provider_query(corr_id, req).await;
                });
            }
            InboundCommand::NodeFileTransferInit(req) => {
                self.handle_node_file_transfer_init(corr_id, req);
            }
            InboundCommand::NodeFileTransferChunk(req) => {
                self.handle_node_file_transfer_chunk(corr_id, req);
            }
            InboundCommand::NodeFileTransferCommit(req) => {
                self.handle_node_file_transfer_commit(corr_id, req);
            }
            InboundCommand::NodeFileTransferAbort(req) => {
                self.handle_node_file_transfer_abort(corr_id, req);
            }
        }
    }
    /// Cleanly terminates all running child agent subprocesses (mainline and side branches),
    /// drains pending approvals/hooks/auth cancels under canonical lock ordering, and stops
    /// background maintenance loops (`ADR 0006`).
    pub async fn shutdown(&self) {
        let _ = self.inner.shutdown_tx.send(true);
        let mut to_close: Vec<LiveAgentHandle> = Vec::new();
        let drained_approvals: Vec<PendingApprovalEntry>;
        {
            // Canonical lock order: sessions -> approvals -> pending_hooks -> auth_cancels.
            let mut sessions = self.inner.sessions.lock().await;
            for sess in sessions.values_mut() {
                if let Some(tx) = sess.active_compaction_cancel.take() {
                    let _ = tx.send(CompactionInterrupt::Disconnected);
                }
                if let Some(tx) = sess.active_turn_cancel.take() {
                    let _ = tx.send(TurnInterrupt::Disconnected);
                }
                if let Some(live) = sess.detach_live() {
                    to_close.push(live);
                }
                for (_, branch_live) in sess.live_branches.drain() {
                    to_close.push(branch_live);
                }
                sess.active_branch_turns.clear();
                sess.pending_branch_disposals.clear();
                sess.cancelled_branches.clear();
                sess.unseen_mainline_entry_ids.clear();
                sess.state.header.has_pending_permission = false;
                sess.state.header.has_pending_question = false;
            }
            drained_approvals = self
                .inner
                .approvals
                .lock()
                .await
                .drain()
                .map(|(_, entry)| entry)
                .collect();
            self.inner.pending_hooks.lock().await.clear();
            let cancels: Vec<_> = self
                .inner
                .auth_cancels
                .lock()
                .await
                .drain()
                .map(|(_, tx)| tx)
                .collect();
            for tx in cancels {
                let _ = tx.send(());
            }
        }
        if !drained_approvals.is_empty() {
            self.finish_cancelled_approvals(drained_approvals).await;
        }
        Self::finish_teardown_handles(to_close, None).await;
        // Bounded join of any concurrent disconnect/delete/reap teardowns that detached their
        // handles from `sessions` before `shutdown()` acquired the `sessions` lock.
        let join_timeout = self.inner.config.runtime.timeouts.shutdown_teardown_join;
        let _ = tokio::time::timeout(join_timeout, async {
            loop {
                let notified = self.inner.teardowns_drained.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.inner.in_flight_teardowns.load(Ordering::Acquire) == 0 {
                    break;
                }
                notified.await;
            }
        })
        .await;
    }

    /// Registers an in-flight teardown while still holding `sessions` (or before detaching a
    /// live subprocess handle) so concurrent [`AcpdEngine::shutdown`] waits for it to finish.
    pub(super) fn begin_in_flight_teardown(&self) -> InFlightTeardownGuard {
        self.inner
            .in_flight_teardowns
            .fetch_add(1, Ordering::AcqRel);
        InFlightTeardownGuard {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Bundles a single optional detached live handle with an [`InFlightTeardownGuard`] acquired
    /// while still holding the `sessions` lock.
    pub(super) fn track_detached_live(&self, live: Option<LiveAgentHandle>) -> DetachedTeardown {
        match live {
            Some(handle) => DetachedTeardown {
                handles: vec![handle],
                _guard: Some(self.begin_in_flight_teardown()),
            },
            None => DetachedTeardown::empty(),
        }
    }

    /// Bundles multiple detached live handles with a single [`InFlightTeardownGuard`] acquired
    /// while still holding the `sessions` lock.
    pub(super) fn track_detached_handles(&self, handles: Vec<LiveAgentHandle>) -> DetachedTeardown {
        if handles.is_empty() {
            DetachedTeardown::empty()
        } else {
            DetachedTeardown {
                handles,
                _guard: Some(self.begin_in_flight_teardown()),
            }
        }
    }

    /// Closes and terminates detached live handles concurrently while holding an already-registered
    /// [`InFlightTeardownGuard`], releasing the guard only after every process tree exits.
    pub(super) async fn finish_teardown_handles(
        mut handles: Vec<LiveAgentHandle>,
        _guard: Option<InFlightTeardownGuard>,
    ) {
        if handles.is_empty() {
            return;
        }
        if handles.len() == 1 {
            let mut live = handles.pop().unwrap();
            live.client.close().await;
            if let Some(mut child) = live.child.take() {
                child.kill_tree().await;
            }
            return;
        }
        let mut join_set = tokio::task::JoinSet::new();
        for mut live in handles {
            join_set.spawn(async move {
                live.client.close().await;
                if let Some(mut child) = live.child.take() {
                    child.kill_tree().await;
                }
            });
        }
        while join_set.join_next().await.is_some() {}
    }

    pub(super) fn push_ops_and_maybe_flush(
        &self,
        sess: &mut ManagedSession,
        ops: Vec<TranscriptDeltaOp>,
    ) {
        if ops.is_empty() {
            return;
        }
        sess.touch_activity();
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

    pub(super) fn emit_delta(&self, delta: crate::hub::SessionDelta) {
        let mut env = Envelope::new(
            new_msg_id(),
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(delta).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        self.emit(env);
    }

    pub(super) fn emit_ack(
        &self,
        correlation_id: String,
        detail: Option<String>,
        session: Option<SessionHeader>,
    ) {
        self.emit_ack_extra(correlation_id, detail, session, BTreeMap::new());
    }

    pub(super) fn emit_ack_extra(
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

    pub(super) fn emit_error(&self, correlation_id: String, code: &str, message: String) {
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

    pub(super) fn emit(&self, env: Envelope) {
        let _ = self.inner.outbound_tx.send(env);
    }

    pub(super) async fn find_manifest(&self, agent_id: &str) -> Option<ProviderManifest> {
        self.inner
            .manifests
            .lock()
            .await
            .iter()
            .find(|m| m.id == agent_id)
            .cloned()
    }

    pub(super) fn emit_typed<T: Serialize>(
        &self,
        message_type: &str,
        correlation_id: Option<String>,
        payload: &T,
    ) {
        let mut env = Envelope::from_typed(new_msg_id(), message_type, now_rfc3339(), payload)
            .unwrap_or_else(|_| {
                Envelope::new(new_msg_id(), message_type, now_rfc3339(), json!({}))
            });
        env.node_id = Some(self.inner.config.node_id.clone());
        env.correlation_id = correlation_id;
        self.emit(env);
    }
}

pub(super) fn current_platform() -> PlatformKind {
    if cfg!(target_os = "windows") {
        PlatformKind::Windows
    } else if cfg!(target_os = "macos") {
        PlatformKind::Macos
    } else if cfg!(target_os = "android") {
        PlatformKind::Android
    } else if cfg!(target_os = "ios") {
        PlatformKind::Ios
    } else {
        PlatformKind::Linux
    }
}

pub(super) fn new_msg_id() -> String {
    format!("msg_{}", Uuid::new_v4().simple())
}
