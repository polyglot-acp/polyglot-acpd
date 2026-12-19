# ADR 0004: Unified Session Compaction, Dual-Track Auto-Compaction, and Segment-Level Telemetry

- **Status:** Accepted
- **Date:** 2026-12-19
- **Repositories:** `polyglot-acpd` (primary), synced with `polyglot` (client ADR 0009)
- **Related:** [ADR 0002](./0002-semantic-events-steering-and-fifo-queue.md), [ADR 0003](./0003-layered-runtime-architecture-and-turn-snapshots.md)

---

## Context

Long-running multi-provider ACP sessions expose three recurring observability and ergonomics gaps:

1. **Fragmented compaction semantics across ACP providers**:
   - ACP has stabilized `compaction_update` session notifications (v1 clients opt in via `clientCapabilities.session.compaction`; v2 clients receive them by default), while manual compaction invocation still varies across providers (e.g., native RPC methods vs `/compact` slash prompts).
   - `acpd-core` previously omitted `session.compaction` during `initialize` and dropped `compaction_update` frames into `ParsedSessionUpdate::Unknown`.
2. **Opaque auto-compaction ceilings**:
   - Standard ACP `usage_update` carries only `{ used, size, cost }`, where `size` reflects raw model capacity (e.g., `1.0M`) even when upstream engines trigger auto-compaction at a lower effective ceiling.
   - Mainstream ACP providers expose deterministic, vendor-specific override knobs (such as `AGY_CLI_AUTO_COMPACT_OVERRIDE` for Antigravity, `CLAUDE_CODE_AUTO_COMPACT_WINDOW` for Claude Code, and config/RPC limits for Codex), while other providers expose no native auto-compact threshold.
   - Client-side latency-knee heuristics are rejected as an auto-compaction trigger because network jitter, proxy throttling, server queueing, and thinking-depth variance cause unacceptably high noise.
3. **Inaccurate turn-level TPS and missing cache hit-rate rollups**:
   - Turn wall-clock duration (`turnDurationMs`) includes prefill/TTFT and all foreground tool-call execution pauses, causing naive `outputTokens / turnDurationMs` TPS calculations to under-report decoding throughput dramatically.
   - Measuring streaming chunk arrival inside `acpd-core` (before coalescer batching and client IPC/WS hops) enables accurate segment-level generation timing and deterministic cache hit-rate computation.

---

## Decision

### 1. Standardized ACP Compaction Lifecycle (`session.compact` & `compaction_update`)

- **Capability negotiation (`providers/acp/client.rs`)**: Declare `clientCapabilities.session.compaction = {}` during `initialize` so ACP v1 agents emit `compaction_update` notifications.
- **Wire & state handling (`providers/acp/wire.rs`, `state/acp_updates.rs`, `protocol/transcript.rs`)**:
  - Parse `compaction_update` (`in_progress`, `completed`, `failed`, `cancelled`, optional `summary`, `tokensBefore`, `tokensAfter`, `trigger`).
  - Persist compaction milestones as additive `TranscriptEntry::Compaction` entries in the mainline transcript and expose live `compactionState` (`idle` | `compacting`) on `SessionUsage` / `SessionHeader`.
  - Retain optional `cost` (`costAmount`, `costCurrency`) from `usage_update`.
- **Unified manual command (`session.compact` Hub command)**:
  - Accepts `{ sessionId, instructions?, trigger? }`.
  - Dispatches via provider-specific strategy declared in `providers/*` and `spec/providers/*.yaml`: native RPC method if advertised/configured (e.g., `session/compact` or vendor RPC) with automatic `-32601` fallback to a `/compact [instructions]` prompt turn.
  - Synthesizes deterministic `compaction_update` start/completion transitions when an upstream agent completes `/compact` without emitting native `compaction_update` frames.

### 2. Dual-Track Deterministic Auto-Compaction

Combine enumerable provider quirk adapters with a universal, deterministic post-turn safety net—with zero hardcoded model-capacity magic tables in business logic:

1. **Track 1 — Native Provider Quirk Passthrough (`providers/*` + `spec/providers/*.yaml`)**:
   - Externalize provider auto-compact env/config keys in provider manifests (e.g., `AGY_CLI_AUTO_COMPACT_OVERRIDE` for `agy`, `CLAUDE_CODE_AUTO_COMPACT_WINDOW` for `claude`).
   - When the host supplies a `compactionPolicy` budget (absolute token count such as `200000` or percentage such as `25%`), `acpd-core` injects the corresponding provider override cleanly at session connect/create time and exposes the resolved `effectiveCompactLimit` in `SessionUsage`.
2. **Track 2 — Unified Post-Turn Auto-Compaction (`runtime/prompt.rs`)**:
   - When `compactionPolicy.postTurnAutoCompact` is enabled and a foreground prompt turn settles cleanly (`StopReason::EndTurn`, idle, no active tool calls), `acpd-core` evaluates `context_used >= resolved_budget`.
   - If triggered (and guarded against consecutive no-progress compaction loops), `acpd-core` executes the unified compaction path automatically, emitting `compaction_update` events before draining any queued prompts.
   - Never interrupts an in-flight turn or active tool loop.

### 3. Segment-Level TPS & Deterministic Cache Hit Rate

Track LLM generation segments directly inside `acpd-core` prior to coalescing (`protocol/transcript.rs`, `runtime/prompt.rs`, `state/acp_updates.rs`):

- **Segment stopwatch**:
  - Reset `segment_wait_start` on `session/prompt` dispatch and when the last in-flight foreground `ToolCall` transitions to a terminal state.
  - Record `ttft_ms` on the first `agent_thought_chunk` or `agent_message_chunk` following a wait.
  - Accumulate `generation_ms` only across active thought/message streaming segments (pausing immediately when a `ToolCall` begins).
  - Track streaming output character deltas to publish smoothed live estimated `live_tps` during generation, then settle `settled_tps = (output_tokens + thought_tokens) / (generation_ms / 1000.0)` when `TokenUsage` arrives at turn completion (falling back gracefully when `generation_ms` is below minimum sample threshold).
- **Cache hit rate**:
  - Apply deterministic inclusive/exclusive `inputTokens` disambiguation against `totalTokens` (matching client ADR semantics) to compute both `last_turn_cache_hit_ratio` and cumulative session `session_cache_read_tokens` / `session_prompt_tokens` (`session_cache_hit_ratio`).
  - Omit ratios (`None`) rather than reporting `0.0` whenever the upstream provider omits `cachedReadTokens`.

---

## Consequences

- **Additive wire compatibility**: Every new field on `SessionUsage`, `SessionCreateRequest`, `SessionUpdateRequest`, `SessionHydrateRequest`, and `TranscriptEntry::Compaction` is optional with safe defaults; existing Hub Protocol v1 clients ignore unknown fields safely.
- **Zero magic thresholds in core logic**: Compaction budgets come strictly from host/user policy or explicit provider metadata, satisfying `AGENTS.md` configuration hygiene.
- **Deterministic observability**: Clients receive accurate, coalescer-free `ttftMs`, `generationMs`, `tps` (live/settled), and `cacheHitRatio` directly from `acpd-core`, enabling thin UI rendering without brittle heuristics.
