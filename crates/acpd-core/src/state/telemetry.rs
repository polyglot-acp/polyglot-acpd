//! Segment-level LLM generation stopwatch and deterministic cache hit-rate calculator (`ADR 0004`).
//!
//! Tracks pure LLM decoding segments inside `acpd-core` prior to coalescer batching and excludes
//! foreground tool execution waits so TPS reflects actual generation speed rather than wall-clock
//! turn duration.

use std::collections::HashSet;
use std::time::Instant;

use crate::acp::TokenUsage;
use crate::config::TelemetryConfig;

/// Disambiguated prompt token breakdown separating uncached input from cache hits.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CacheBreakdown {
    /// Prompt tokens read from provider prompt cache (`cachedReadTokens`).
    pub cached_read: u64,
    /// Total prompt input denominator (`uncached_input + cached_read + cached_write`).
    pub prompt_total: u64,
    /// Deterministic cache hit ratio in `0.0..=1.0`.
    pub hit_ratio: f64,
}

/// Computes deterministic cache hit breakdown from an ACP [`TokenUsage`] payload.
///
/// Returns `None` when the upstream provider omits `cached_read_tokens` (avoiding misleading `0%`
/// reports) or when total prompt input is zero. Automatically disambiguates inclusive
/// (`inputTokens` already includes cached tokens, e.g. OpenAI/Codex) vs exclusive (`inputTokens`
/// excludes cached tokens, e.g. Antigravity/Anthropic) conventions using `totalTokens`.
pub fn compute_cache_breakdown(usage: &TokenUsage) -> Option<CacheBreakdown> {
    let cached_read = usage.cached_read_tokens?;
    let cached_write = usage.cached_write_tokens.unwrap_or(0);
    let cached_total = cached_read.saturating_add(cached_write);
    let raw_input = usage.input_tokens.unwrap_or(0);
    let thought = usage.thought_tokens.unwrap_or(0);
    let output = usage.output_tokens.unwrap_or(0);
    let reported_total = usage.total_tokens.unwrap_or(0);

    let input_includes_cached =
        if reported_total > 0 && cached_total > 0 && raw_input >= cached_total {
            // Check both conventions with and without thought tokens counted in totalTokens.
            let excl_no_thought = raw_input
                .saturating_add(cached_total)
                .saturating_add(output)
                .abs_diff(reported_total);
            let excl_with_thought = raw_input
                .saturating_add(cached_total)
                .saturating_add(thought)
                .saturating_add(output)
                .abs_diff(reported_total);
            let incl_no_thought = raw_input.saturating_add(output).abs_diff(reported_total);
            let incl_with_thought = raw_input
                .saturating_add(thought)
                .saturating_add(output)
                .abs_diff(reported_total);
            incl_no_thought.min(incl_with_thought) < excl_no_thought.min(excl_with_thought)
        } else {
            false
        };

    let uncached_input = if input_includes_cached {
        raw_input.saturating_sub(cached_total)
    } else {
        raw_input
    };
    let prompt_total = uncached_input.saturating_add(cached_total);
    if prompt_total == 0 {
        return None;
    }
    let hit_ratio = (cached_read as f64 / prompt_total as f64).clamp(0.0, 1.0);
    Some(CacheBreakdown {
        cached_read,
        prompt_total,
        hit_ratio,
    })
}

/// Estimates incremental output tokens for a streamed chunk using ASCII vs non-ASCII factors.
pub fn estimate_chunk_tokens(text: &str, cfg: &TelemetryConfig) -> f64 {
    let mut est = 0.0_f64;
    for ch in text.chars() {
        if ch.is_ascii() {
            est += cfg.ascii_tokens_per_char;
        } else {
            est += cfg.non_ascii_tokens_per_char;
        }
    }
    est
}

/// Settled telemetry metrics emitted when a turn completes.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct SettledTurnTelemetry {
    /// Time from prompt dispatch to first streamed thought or message chunk (ms).
    pub ttft_ms: Option<u64>,
    /// Cumulative active LLM generation time excluding tool-call execution pauses (ms).
    pub generation_ms: Option<u64>,
    /// Settled output decoding throughput in tokens/second (prefers reported `output + thought`).
    pub settled_tps: Option<f64>,
}

/// Per-session stopwatch tracking active LLM decoding segments and smoothed live streaming TPS.
#[derive(Debug, Clone, Default)]
pub struct TurnTelemetryTracker {
    /// Whether a foreground prompt turn is currently active.
    active: bool,
    /// Timestamp when the runtime began waiting for the model (prompt start or last tool end).
    segment_wait_start: Option<Instant>,
    /// Recorded time-to-first-token for the current turn (ms).
    ttft_ms: Option<u64>,
    /// Start of the currently active continuous streaming segment (`None` while waiting/in tool).
    active_gen_start: Option<Instant>,
    /// Timestamp of the most recent streamed chunk within the active segment (prevents post-stream
    /// RPC return overhead from inflating `generation_ms`).
    last_chunk_at: Option<Instant>,
    /// Completed generation duration accumulated across earlier segments in this turn (ms).
    accumulated_gen_ms: u64,
    /// Deduplicated set of currently executing foreground tool call IDs pausing generation timing.
    in_flight_tools: HashSet<String>,
    /// Cumulative heuristic output token estimate across streamed thought/message chunks.
    streamed_est_tokens: f64,
    /// Last smoothed live TPS value computed during this turn.
    smoothed_live_tps: Option<f64>,
    /// Timestamp of the last throttled live TPS delta emission.
    last_live_emit: Option<Instant>,
}

impl TurnTelemetryTracker {
    /// Resets the stopwatch for a newly dispatched foreground prompt turn.
    pub fn on_turn_start(&mut self, now: Instant) {
        self.active = true;
        self.segment_wait_start = Some(now);
        self.ttft_ms = None;
        self.active_gen_start = None;
        self.last_chunk_at = None;
        self.accumulated_gen_ms = 0;
        self.in_flight_tools.clear();
        self.streamed_est_tokens = 0.0;
        self.smoothed_live_tps = None;
        self.last_live_emit = None;
    }

    /// Records an incoming `agent_thought_chunk` or `agent_message_chunk` and optionally returns
    /// an updated smoothed `live_tps` when the emission cadence threshold is satisfied.
    pub fn on_stream_chunk(
        &mut self,
        now: Instant,
        text: &str,
        cfg: &TelemetryConfig,
    ) -> Option<f64> {
        if text.is_empty() {
            return None;
        }
        if !self.active {
            self.on_turn_start(now);
        }
        if let Some(wait_start) = self.segment_wait_start.take() {
            if self.ttft_ms.is_none() {
                self.ttft_ms = Some(now.duration_since(wait_start).as_millis() as u64);
            }
        }
        if self.active_gen_start.is_none() {
            self.active_gen_start = Some(now);
        }
        self.last_chunk_at = Some(now);
        self.streamed_est_tokens += estimate_chunk_tokens(text, cfg);

        let total_gen_ms = self.current_generation_ms(now);
        if total_gen_ms < cfg.min_live_sample_ms || self.streamed_est_tokens < 1.0 {
            return None;
        }
        let should_emit = self.last_live_emit.map_or(true, |prev| {
            now.duration_since(prev).as_millis() as u64 >= cfg.live_tps_emit_interval_ms
        });
        if !should_emit {
            return None;
        }
        let instant_tps = self.streamed_est_tokens / (total_gen_ms as f64 / 1000.0);
        let alpha = cfg.live_tps_ema_alpha.clamp(0.05, 1.0);
        let smoothed = match self.smoothed_live_tps {
            Some(prev) => prev * (1.0 - alpha) + instant_tps * alpha,
            None => instant_tps,
        };
        let rounded = (smoothed * 10.0).round() / 10.0;
        self.smoothed_live_tps = Some(rounded);
        self.last_live_emit = Some(now);
        Some(rounded)
    }

    /// Pauses generation timing when a foreground tool call begins executing.
    pub fn on_tool_start(&mut self, now: Instant, tool_call_id: &str) {
        if !self.active {
            return;
        }
        if let Some(wait_start) = self.segment_wait_start.take() {
            if self.ttft_ms.is_none() {
                self.ttft_ms = Some(now.duration_since(wait_start).as_millis() as u64);
            }
        }
        self.flush_active_gen(now);
        self.in_flight_tools.insert(tool_call_id.to_string());
    }

    /// Marks a foreground tool call terminal; resumes wait-for-model timer once all tools finish.
    pub fn on_tool_end(&mut self, now: Instant, tool_call_id: &str) {
        if !self.active {
            return;
        }
        if let Some(wait_start) = self.segment_wait_start.take() {
            if self.ttft_ms.is_none() {
                self.ttft_ms = Some(now.duration_since(wait_start).as_millis() as u64);
            }
        }
        self.in_flight_tools.remove(tool_call_id);
        if self.in_flight_tools.is_empty() && self.active_gen_start.is_none() {
            self.segment_wait_start = Some(now);
        }
    }

    /// Finalizes generation timing on turn settlement and returns settled TPS/TTFT metrics.
    pub fn on_turn_settle(
        &mut self,
        now: Instant,
        usage: Option<&TokenUsage>,
        cfg: &TelemetryConfig,
    ) -> SettledTurnTelemetry {
        if !self.active {
            return SettledTurnTelemetry::default();
        }
        self.flush_active_gen(now);
        let gen_ms = self.accumulated_gen_ms;
        let ttft_ms = self.ttft_ms;

        let settled_tps = if gen_ms >= cfg.min_settled_gen_ms {
            let gen_secs = gen_ms as f64 / 1000.0;
            let exact_tokens = usage.and_then(|u| {
                let out = u.output_tokens.unwrap_or(0);
                let thought = u.thought_tokens.unwrap_or(0);
                let sum = out.saturating_add(thought);
                (sum > 0).then_some(sum as f64)
            });
            let tokens = exact_tokens
                .or_else(|| (self.streamed_est_tokens >= 1.0).then_some(self.streamed_est_tokens));
            tokens.map(|t| ((t / gen_secs) * 10.0).round() / 10.0)
        } else {
            None
        };

        self.active = false;
        self.segment_wait_start = None;
        self.active_gen_start = None;
        self.last_chunk_at = None;
        self.in_flight_tools.clear();
        self.smoothed_live_tps = None;
        self.last_live_emit = None;

        SettledTurnTelemetry {
            ttft_ms,
            generation_ms: (gen_ms > 0).then_some(gen_ms),
            settled_tps,
        }
    }

    /// Resets any open state if the upstream connection drops unexpectedly.
    pub fn reset(&mut self) {
        *self = Self::default();
    }

    fn flush_active_gen(&mut self, now: Instant) {
        let last_chunk = self.last_chunk_at.take();
        if let Some(start) = self.active_gen_start.take() {
            let end = match last_chunk {
                Some(last) if last > start => last,
                _ => now,
            };
            self.accumulated_gen_ms = self
                .accumulated_gen_ms
                .saturating_add(end.duration_since(start).as_millis() as u64);
        }
    }

    fn current_generation_ms(&self, now: Instant) -> u64 {
        let live = self
            .active_gen_start
            .map_or(0, |s| now.duration_since(s).as_millis() as u64);
        self.accumulated_gen_ms.saturating_add(live)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn cache_breakdown_handles_exclusive_and_inclusive_input_conventions() {
        // Antigravity exclusive convention: 17843 + 13021 + 117 = 30981 (thoughtTokens excluded).
        let agy = TokenUsage {
            input_tokens: Some(17_843),
            output_tokens: Some(117),
            cached_read_tokens: Some(13_021),
            cached_write_tokens: Some(0),
            thought_tokens: Some(79),
            total_tokens: Some(30_981),
        };
        let b1 = compute_cache_breakdown(&agy).expect("agy breakdown");
        assert_eq!(b1.cached_read, 13_021);
        assert_eq!(b1.prompt_total, 30_864);
        assert!((b1.hit_ratio - (13_021.0 / 30_864.0)).abs() < 1e-6);

        // Codex/OpenAI inclusive convention: inputTokens already includes cachedReadTokens.
        let codex = TokenUsage {
            input_tokens: Some(50_000),
            output_tokens: Some(1_000),
            cached_read_tokens: Some(40_000),
            cached_write_tokens: Some(0),
            thought_tokens: Some(500),
            total_tokens: Some(51_000),
        };
        let b2 = compute_cache_breakdown(&codex).expect("codex breakdown");
        assert_eq!(b2.cached_read, 40_000);
        assert_eq!(b2.prompt_total, 50_000);
        assert!((b2.hit_ratio - 0.8).abs() < 1e-6);

        // Missing cached_read_tokens must yield None (never fake 0%).
        let no_cache = TokenUsage {
            input_tokens: Some(10_000),
            output_tokens: Some(200),
            cached_read_tokens: None,
            cached_write_tokens: None,
            thought_tokens: None,
            total_tokens: Some(10_200),
        };
        assert!(compute_cache_breakdown(&no_cache).is_none());
    }

    #[test]
    fn segment_stopwatch_excludes_ttft_and_tool_call_pauses() {
        let cfg = TelemetryConfig::default();
        let mut tracker = TurnTelemetryTracker::default();
        let t0 = Instant::now();
        tracker.on_turn_start(t0);

        // 1.5s prefill/TTFT wait, then 1.0s streaming generation.
        let t1 = t0 + Duration::from_millis(1500);
        let _ = tracker.on_stream_chunk(t1, "Hello world ", &cfg);
        let t2 = t1 + Duration::from_millis(1000);
        let live = tracker.on_stream_chunk(t2, "streaming response text.", &cfg);
        assert!(live.is_some());

        // 4.0s foreground tool execution pause must NOT count toward generation_ms.
        tracker.on_tool_start(t2, "tool-1");
        // Duplicate start for the same tool_call_id must be deduplicated.
        tracker.on_tool_start(t2, "tool-1");
        let t3 = t2 + Duration::from_millis(4000);
        tracker.on_tool_end(t3, "tool-1");
        // Duplicate terminal update must not underflow or corrupt state.
        tracker.on_tool_end(t3, "tool-1");

        // 0.8s post-tool prefill wait, then 1.0s final generation.
        let t4 = t3 + Duration::from_millis(800);
        let _ = tracker.on_stream_chunk(t4, "Final answer.", &cfg);
        let t5 = t4 + Duration::from_millis(1000);

        let usage = TokenUsage {
            input_tokens: Some(5000),
            output_tokens: Some(160),
            cached_read_tokens: Some(4000),
            cached_write_tokens: Some(0),
            thought_tokens: Some(40),
            total_tokens: Some(9200),
        };
        let settled = tracker.on_turn_settle(t5, Some(&usage), &cfg);
        assert_eq!(settled.ttft_ms, Some(1500));
        assert_eq!(settled.generation_ms, Some(2000));
        // (160 + 40) tokens / 2.0s = 100.0 tok/s
        assert_eq!(settled.settled_tps, Some(100.0));
    }

    #[test]
    fn segment_stopwatch_trims_post_stream_tail_delay_and_records_tool_first_ttft() {
        let cfg = TelemetryConfig::default();
        let mut tracker = TurnTelemetryTracker::default();
        let t0 = Instant::now();
        tracker.on_turn_start(t0);

        // Model immediately invokes a tool after 400ms (before any text chunk).
        let t1 = t0 + Duration::from_millis(400);
        tracker.on_tool_start(t1, "call-first");
        let t2 = t1 + Duration::from_millis(2000);
        tracker.on_tool_end(t2, "call-first");

        // Model streams 2 chunks across 1.0s, then RPC lags 5.0s before returning.
        let t3 = t2 + Duration::from_millis(300);
        let _ = tracker.on_stream_chunk(t3, "Chunk A ", &cfg);
        let t4 = t3 + Duration::from_millis(1000);
        let _ = tracker.on_stream_chunk(t4, "Chunk B.", &cfg);
        let t5 = t4 + Duration::from_millis(5000);

        let usage = TokenUsage {
            input_tokens: Some(1000),
            output_tokens: Some(100),
            cached_read_tokens: None,
            cached_write_tokens: None,
            thought_tokens: None,
            total_tokens: Some(1100),
        };
        let settled = tracker.on_turn_settle(t5, Some(&usage), &cfg);
        // TTFT must reflect initial 400ms tool invocation, not post-tool latency.
        assert_eq!(settled.ttft_ms, Some(400));
        // Multi-chunk segment flushes at last_chunk_at (t4), excluding the 5.0s RPC tail delay.
        assert_eq!(settled.generation_ms, Some(1000));
        assert_eq!(settled.settled_tps, Some(100.0));
    }
}
