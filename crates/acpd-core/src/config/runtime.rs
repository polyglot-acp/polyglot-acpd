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
    /// Post-prompt channel drain window allowing buffered fork/ephemeral chunks to flush cleanly.
    pub stream_drain_grace: Duration,
    /// Minimum floor applied to provider manifest `connect_timeout_secs` during ACP `initialize`.
    pub min_connect_init: Duration,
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
            stream_drain_grace: Duration::from_millis(120),
            min_connect_init: Duration::from_secs(5),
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
}

impl Default for RuntimeLimits {
    fn default() -> Self {
        Self {
            max_delegation_depth: 5,
            max_inline_image_bytes: 8 * 1024 * 1024,
            outbound_channel_capacity: 4096,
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
}
