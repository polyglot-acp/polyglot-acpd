//! Operational timeout budgets and structural safety bounds (`ADR 0003` / `AGENTS.md §3`).
//!
//! Every runtime knob that previously lived as a scattered constant or inline `Duration::from_*`
//! call inside `engine/` is consolidated here so callers and SDK embedders can override them
//! from a single configuration surface.

use std::time::Duration;

/// Timeout budgets governing external ACP subprocess and RPC waits (`ADR 0003`, `ADR 0007 §3.4`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeoutBudget {
    /// Budget for Path A native `session/fork` branch summarization before falling back.
    pub summary_fork: Duration,
    /// Budget for Path B ephemeral `session/new` branch summarization before degrading to verbatim.
    pub summary_ephemeral: Duration,
    /// Grace window for `session/close` + `session/delete` during terminal branch or fork disposal.
    pub upstream_disposal: Duration,
    /// Bounded wait for in-flight child process-tree teardowns during [`AcpdEngine::shutdown`].
    pub shutdown_teardown_join: Duration,
    /// Post-prompt channel drain window allowing buffered fork/ephemeral chunks to flush cleanly.
    pub stream_drain_grace: Duration,
    /// Minimum floor applied to provider manifest `connect_timeout_secs` during ACP `initialize`.
    pub min_connect_init: Duration,
    /// Timeout for ACP session establishment RPCs (`session/resume`, `session/load`, `session/new`).
    pub session_setup: Duration,
    /// Engine applies this optional wall-clock watchdog to a single `session.compact` pass (`None`
    /// by default; embedders and liveness/chaos tests inject `Some`).
    pub compaction: Option<Duration>,
    /// Grace window after cooperative `session/cancel` before force-aborting a hung RPC and tearing
    /// down the unresponsive live transport so the session is guaranteed to unlock.
    pub cancel_grace: Duration,
    /// Timeout for foreground session control RPCs (`session/set_config_option`, `set_model`, `set_mode`).
    pub control_rpc: Duration,
    /// Optional wall-clock watchdog for foreground `session/prompt` turns (`None` by default;
    /// injectable by embedders and liveness/chaos tests).
    pub prompt_turn: Option<Duration>,
    /// Minimum floor applied during one-shot `provider.probe` capability inspection.
    pub provider_probe_min: Duration,
    /// Timeout for each `session/set_config_option` call during model capability probing.
    pub provider_probe_model_config: Duration,
    /// Short drain window after `session/new` during `provider.probe` so slash commands arrive.
    pub provider_probe_commands_drain: Duration,
    /// Minimum floor applied during `provider.auth` handshakes and `logout_first` cleanup.
    pub provider_auth_min: Duration,
    /// Timeout for required extension RPCs during `provider.query` (e.g. `_x.ai/billing`).
    pub provider_query_rpc: Duration,
    /// Timeout for optional extension RPCs during `provider.query` (e.g. account info).
    pub provider_query_optional_rpc: Duration,
    /// Timeout for `session/new` and `session/prompt` during prompt-based `provider.query` (e.g. `/status`).
    pub provider_query_prompt: Duration,
    /// Post-query drain window allowing buffered `provider.query` prompt chunks to finish arriving.
    pub provider_query_drain: Duration,
    /// Debounce window before yielding an active foreground turn waiting solely on detached background tasks (`ADR 0002`).
    pub background_yield_debounce: Duration,
    /// Grace window before firing Track 2 mid-turn auto-compaction `session/cancel` when a
    /// `usage_update` crosses the budget while no foreground tool is active, allowing an
    /// immediately following `tool_call` from the same planner step to attach and defer cancel
    /// until `ToolBoundaryReached` (`ADR 0004 v2`).
    pub mid_turn_auto_compact_grace: Duration,
    /// Minimum floor (in milliseconds) for the event-driven delta coalescer flush cadence.
    pub min_coalesce_window_ms: u32,
}

impl Default for TimeoutBudget {
    fn default() -> Self {
        Self {
            summary_fork: Duration::from_secs(20),
            summary_ephemeral: Duration::from_secs(25),
            upstream_disposal: Duration::from_secs(3),
            shutdown_teardown_join: Duration::from_secs(6),
            stream_drain_grace: Duration::from_millis(120),
            min_connect_init: Duration::from_secs(5),
            session_setup: Duration::from_secs(30),
            compaction: None,
            cancel_grace: Duration::from_millis(1500),
            control_rpc: Duration::from_secs(15),
            prompt_turn: None,
            provider_probe_min: Duration::from_secs(10),
            provider_probe_model_config: Duration::from_secs(5),
            provider_probe_commands_drain: Duration::from_millis(80),
            provider_auth_min: Duration::from_secs(15),
            provider_query_rpc: Duration::from_secs(15),
            provider_query_optional_rpc: Duration::from_secs(6),
            provider_query_prompt: Duration::from_secs(25),
            provider_query_drain: Duration::from_millis(150),
            background_yield_debounce: Duration::from_millis(300),
            mid_turn_auto_compact_grace: Duration::from_millis(120),
            min_coalesce_window_ms: 4,
        }
    }
}

/// Structural safety bounds governing side-branch fan-out and summarization (`ADR 0007 v2`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchLimits {
    /// Maximum allowed nesting depth for side-branch fan-out (prevents recursive fan-out storms).
    pub max_fanout_depth: u64,
    /// Maximum concurrent target branches permitted in a single `session.branch.broadcast` request.
    pub max_fanout_targets: usize,
    /// Default character threshold below which single-turn replies insert inline onto `main` (`ADR 0007 §3.2`).
    pub inline_max_chars: usize,
    /// Character ceiling for branch transcripts seeded into Path B ephemeral summarization.
    pub ephemeral_summary_max_transcript_chars: usize,
}

impl Default for BranchLimits {
    fn default() -> Self {
        Self {
            max_fanout_depth: 1,
            max_fanout_targets: 10,
            inline_max_chars: 2_000,
            ephemeral_summary_max_transcript_chars: 12_000,
        }
    }
}

/// General runtime capacity and safety bounds across sessions (`ADR 0002`, Hub Protocol v1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeLimits {
    /// Maximum cross-session delegation chain length (loop guard for `send_to_session`).
    pub max_delegation_depth: usize,
    /// Maximum file size (bytes) read inline as base64 image blocks on `prompt.send`.
    pub max_inline_image_bytes: u64,
    /// Broadcast ring capacity for outbound Hub Protocol envelopes before slow receivers lag.
    pub outbound_channel_capacity: usize,
    /// Maximum character length of the compact `summary` carried in `orchestration.child_completed`
    /// push events (`TD-002a`).
    pub max_child_completion_summary_chars: usize,
}

impl Default for RuntimeLimits {
    fn default() -> Self {
        Self {
            max_delegation_depth: 5,
            max_inline_image_bytes: 8 * 1024 * 1024,
            outbound_channel_capacity: 4096,
            max_child_completion_summary_chars: 500,
        }
    }
}

/// Segment-level generation TPS and telemetry sampling parameters (`ADR 0004`).
#[derive(Debug, Clone, PartialEq)]
pub struct TelemetryConfig {
    /// Minimum accumulated generation duration (ms) before emitting a live streaming TPS estimate.
    pub min_live_sample_ms: u64,
    /// Minimum wall-clock interval (ms) between live streaming `UsageUpdate` TPS emissions.
    pub live_tps_emit_interval_ms: u64,
    /// Minimum accumulated generation duration (ms) required to compute a settled turn `decode_tps`.
    pub min_settled_gen_ms: u64,
    /// EMA smoothing factor (`0.0..=1.0`) applied to live streaming TPS updates.
    pub live_tps_ema_alpha: f64,
    /// Heuristic tokens-per-character factor for ASCII characters during live streaming TPS estimation.
    pub ascii_tokens_per_char: f64,
    /// Heuristic tokens-per-character factor for non-ASCII / CJK characters during live streaming TPS estimation.
    pub non_ascii_tokens_per_char: f64,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            min_live_sample_ms: 250,
            live_tps_emit_interval_ms: 350,
            min_settled_gen_ms: 100,
            live_tps_ema_alpha: 0.35,
            ascii_tokens_per_char: 0.27,
            non_ascii_tokens_per_char: 0.75,
        }
    }
}

/// Operational bounds for the external MCP keyring Data Plane bridge (`PLG-8`, `AGENTS.md §3`).
///
/// Centralizes search pagination defaults/caps, Data Plane RPC timeouts, and NDJSON response frame
/// memory ceilings so hosts and tests can tune or override them without scattered magic constants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalMcpBridgeConfig {
    /// Default number of tool descriptors returned by `polyglot_external_mcp_search` when the
    /// caller omits `limit` (keeps on-demand tool discovery compact inside the model context).
    pub default_search_limit: usize,
    /// Hard upper bound for `polyglot_external_mcp_search.limit`, aligned with
    /// `keyring-protocol-v1.schema.json` (`SearchToolsPayload.limit.maximum = 100`).
    pub max_search_limit: usize,
    /// End-to-end timeout applied to a single Data Plane request (`external_mcp.search` or
    /// `external_mcp.call`), covering local IPC plus remote MCP upstream execution and OAuth refresh.
    pub request_timeout: Duration,
    /// Maximum UTF-8 byte length accepted for a single NDJSON response line from the keyring
    /// Data Plane (1 MiB, matching `keyring-daemon`'s `MAX_NDJSON_FRAME_BYTES` OOM protection).
    pub max_response_frame_bytes: usize,
    /// Fallback non-empty `CallerContext.nodeId` used when [`crate::mcp::McpCallContext::local_node_id`]
    /// is unset (`keyring-protocol-v1.schema.json` requires `nodeId.minLength >= 1`).
    pub default_node_id: String,
}

impl Default for ExternalMcpBridgeConfig {
    fn default() -> Self {
        Self {
            default_search_limit: 10,
            max_search_limit: 100,
            request_timeout: Duration::from_secs(30),
            max_response_frame_bytes: 1024 * 1024,
            default_node_id: "local".to_string(),
        }
    }
}

/// Standardized `polyglot_app` MCP protocol operational knobs (`ADR 0005`, `AGENTS.md §3`).
///
/// Centralizes timeout clamps, short-probe guidance thresholds, and bounded transcript/diff
/// pagination limits shared across `acpd-core::mcp` schema descriptions, validation, and hosts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpProtocolConfig {
    /// Default MCP protocol version advertised when a client omits `params.protocolVersion`.
    pub default_protocol_version: String,
    /// Recommended upper bound (seconds) for synchronous `waitForTurn: true` short probes (`ADR 0005`).
    pub sync_probe_recommended_max_sec: u32,
    /// Default `timeoutSec` applied when `polyglot_send_to_session` runs with `waitForTurn: true`.
    pub send_wait_default_timeout_sec: u32,
    /// Minimum permitted `timeoutSec` for `polyglot_send_to_session`.
    pub send_wait_min_timeout_sec: u32,
    /// Maximum permitted `timeoutSec` for `polyglot_send_to_session`.
    pub send_wait_max_timeout_sec: u32,
    /// Default `timeoutSec` for `polyglot_branch_fanout` when `waitForCompletion: true`.
    pub branch_wait_default_timeout_sec: u32,
    /// Minimum permitted `timeoutSec` for `polyglot_branch_fanout`.
    pub branch_wait_min_timeout_sec: u32,
    /// Maximum permitted `timeoutSec` for `polyglot_branch_fanout`.
    pub branch_wait_max_timeout_sec: u32,
    /// Maximum allowed side-branch fan-out nesting depth advertised & enforced by the MCP router.
    pub branch_max_fanout_depth: u64,
    /// Maximum number of target agents permitted per `polyglot_branch_fanout` call.
    pub branch_max_fanout_targets: usize,
    /// Maximum cross-session delegation chain length enforced by the MCP router on `polyglot_send_to_session`.
    pub max_delegation_depth: usize,
    /// Default `tailTurns` returned by `polyglot_read_session`.
    pub read_default_tail_turns: u32,
    /// Maximum `tailTurns` accepted by `polyglot_read_session`.
    pub read_max_tail_turns: u32,
    /// Default `maxEntries` returned by `polyglot_read_session`.
    pub read_default_max_entries: u32,
    /// Maximum `maxEntries` accepted by `polyglot_read_session`.
    pub read_max_max_entries: u32,
    /// Minimum `maxCharsPerEntry` accepted by `polyglot_read_session`.
    pub read_min_chars_per_entry: u32,
    /// Default `maxCharsPerEntry` returned by `polyglot_read_session`.
    pub read_default_max_chars_per_entry: u32,
    /// Maximum `maxCharsPerEntry` accepted by `polyglot_read_session`.
    pub read_max_chars_per_entry: u32,
    /// Default `limit` returned by `polyglot_search_sessions`.
    pub search_default_limit: u32,
    /// Maximum `limit` accepted by `polyglot_search_sessions`.
    pub search_max_limit: u32,
    /// Minimum `maxCharsPerDiff` accepted by `polyglot_read_session_diffs`.
    pub diff_min_chars: u32,
    /// Default `maxCharsPerDiff` returned by `polyglot_read_session_diffs`.
    pub diff_default_max_chars: u32,
    /// Maximum `maxCharsPerDiff` accepted by `polyglot_read_session_diffs`.
    pub diff_max_chars: u32,
    /// Operational bounds for the opt-in external MCP keyring Data Plane bridge (`PLG-8`).
    pub external_mcp: ExternalMcpBridgeConfig,
}

impl Default for McpProtocolConfig {
    fn default() -> Self {
        let branch_defaults = BranchLimits::default();
        let runtime_defaults = RuntimeLimits::default();
        Self {
            default_protocol_version: "2025-06-18".to_string(),
            sync_probe_recommended_max_sec: 15,
            send_wait_default_timeout_sec: 120,
            send_wait_min_timeout_sec: 5,
            send_wait_max_timeout_sec: 600,
            branch_wait_default_timeout_sec: 120,
            branch_wait_min_timeout_sec: 1,
            branch_wait_max_timeout_sec: 300,
            branch_max_fanout_depth: branch_defaults.max_fanout_depth,
            branch_max_fanout_targets: branch_defaults.max_fanout_targets,
            max_delegation_depth: runtime_defaults.max_delegation_depth,
            read_default_tail_turns: 12,
            read_max_tail_turns: 100,
            read_default_max_entries: 80,
            read_max_max_entries: 200,
            read_min_chars_per_entry: 256,
            read_default_max_chars_per_entry: 8_000,
            read_max_chars_per_entry: 32_000,
            search_default_limit: 20,
            search_max_limit: 100,
            diff_min_chars: 256,
            diff_default_max_chars: 6_000,
            diff_max_chars: 24_000,
            external_mcp: ExternalMcpBridgeConfig::default(),
        }
    }
}

/// Diagnostic safety-net idle reaper budgets (`ADR 0006`, `AGENTS.md §3`).
///
/// The engine-level reaper is strictly a backstop for missed host disconnects, stale `Error`
/// sessions, and headless daemon workloads—never a substitute for clean primary teardown paths.
/// Every intervention increments diagnostic counters and records a bounded history entry so
/// sawtooth memory patterns can be traced back to the leaking caller path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdleReaperConfig {
    /// Enables the background backstop reaper task when at least one TTL is non-zero.
    pub enabled: bool,
    /// Cadence between background backstop sweep passes.
    pub sweep_interval: Duration,
    /// Idle duration before backstop-disconnecting an eligible live mainline or side-branch
    /// handle (`Duration::ZERO` disables automatic disconnect). Defaults strictly above typical
    /// host prompt-cache-aligned disconnect windows (`8–12 min`).
    pub idle_disconnect_ttl: Duration,
    /// Idle duration before backstop-evicting an eligible disconnected, unsubscribed
    /// `ManagedSession` from `EngineInner.sessions` (`Duration::ZERO` disables automatic eviction).
    pub idle_evict_ttl: Duration,
    /// Maximum number of recent diagnostic intervention records retained in memory.
    pub max_recent_interventions: usize,
}

impl Default for IdleReaperConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            sweep_interval: Duration::from_secs(60),
            idle_disconnect_ttl: Duration::from_secs(30 * 60),
            idle_evict_ttl: Duration::from_secs(60 * 60),
            max_recent_interventions: 64,
        }
    }
}

/// Aggregate operational configuration injected into `AcpdEngine` via `EngineConfig` (`ADR 0003`).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RuntimeConfig {
    /// Externalized timeout and retry/drain budgets.
    pub timeouts: TimeoutBudget,
    /// Side-branch fan-out and summarization limits.
    pub branch_limits: BranchLimits,
    /// General session safety and channel capacity bounds.
    pub limits: RuntimeLimits,
    /// Segment-level generation telemetry sampling parameters (`ADR 0004`).
    pub telemetry: TelemetryConfig,
    /// Standardized `polyglot_app` MCP protocol bounds and defaults (`ADR 0005`).
    pub mcp: McpProtocolConfig,
    /// Diagnostic safety-net idle reaper budgets (`ADR 0006`).
    pub idle_reaper: IdleReaperConfig,
}
