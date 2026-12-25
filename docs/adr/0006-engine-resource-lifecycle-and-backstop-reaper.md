# ADR 0006: Engine Resource Lifecycle Pairing, Diagnostic Backstop Reaper, and Process Invariants

- **Status:** Accepted
- **Date:** 2026-12-26
- **Repositories:** `polyglot-acpd` (`acpd-core`, `acpd-ffi`, `acpd-daemon`), consumed by `polyglot` (Desktop, ADR 0015), `polyglot-server`, and headless nodes
- **Related:** [ADR 0003](./0003-layered-runtime-architecture-and-turn-snapshots.md), [ADR 0004](./0004-unified-compaction-and-segment-telemetry.md), `polyglot` ADR 0015

---

## Context

`AcpdEngine` is designed to operate as a 7×24 always-on compute runtime—embedded via `acpd-ffi` inside Desktop (`polyglot.exe`) or headless via `acpd-daemon`. Production multi-day Desktop telemetry (5.5+ days continuous uptime) surfaced two structural lifecycle gaps:

1. **No engine-level safety net when a host misses or delays `session.disconnect`:** `acpd-core` previously relied 100% on the host (e.g. Flutter `SessionManager`) to invoke `session.disconnect(evict: true)`. If a host skipped an active tab, dropped a disconnect call on an `Error`-state session, or ran in headless daemon mode without a host-side reaper, idle `ManagedChild` process trees (`agy`/`claude`/`codex` + stdio MCP children, ~420–550 MB each) and in-memory `ManagedSession` state remained resident indefinitely.
2. **No systematic Pairing & Reaping invariant guardrail across chaos paths:** While `liveness_invariants.rs` already verifies deadlock freedom and atomic turn settlement across fault-injected paths, it did not assert strict **acquire/release pairing** (`spawned_transports == closed_transports`, zero leaked children, zero lingering approvals/hooks, zero un-evicted session entries) across every normal, timeout, cancel, EOF, branch, and disconnect route.

---

## Decision

### 1. Primary Principle: Clean Paired Code Paths First, Reaper Strictly as a Diagnostic Backstop

Resource cleanup MUST happen on the primary lifecycle path (`session.disconnect`, `prompt.cancel`, `PeerEvent::Closed`, `session.branch.dispose`, setup timeout `kill_tree()`, `shutdown()`).

The engine-level Idle Reaper is **explicitly a safety-net backstop**, NOT a primary cleanup mechanism to mask upstream leaks:

- Every time the backstop reaper actually intervenes to disconnect an idle live handle or evict a stale session, `acpd-core` MUST:
  1. Increment monotonic diagnostic counters (`disconnect_interventions`, `evict_interventions`, `branch_disconnect_interventions`).
  2. Record a bounded ring buffer (`EngineResourceTelemetry.recent_interventions`, capped at `max_recent_interventions`) capturing `(timestamp, session_id, action, reason, idle_secs)` (e.g., `host_missed_disconnect`, `stale_error_session`, `idle_side_branch`, `idle_session_eviction`).
  3. Emit a structured `tracing::warn!` event so operators and health probes can immediately spot sawtooth memory patterns ("锯齿状规律") and trace back the leaking caller path rather than silently papering over it.

### 2. Grounded Backstop Budgets (`IdleReaperConfig` in `config/runtime.rs`)

Add `IdleReaperConfig` to `RuntimeConfig` with zero magic constants in `runtime/`:

- **`enabled: bool`** (default `true`; setting `enabled = false` or setting both `idle_disconnect_ttl` and `idle_evict_ttl` to `Duration::ZERO` disables background sweeping cleanly).
- **`sweep_interval: Duration`** (default `60s`). Background task uses `Arc::downgrade(&engine.inner)` plus a sticky `tokio::sync::watch::channel(false)` shutdown signal so it exits deterministically on engine drop or `shutdown()` with zero lost wakeups.
- **`idle_disconnect_ttl: Duration`** (default `30 min`): Conservative safety-net ceiling strictly above host-side prompt-cache-aligned disconnect budgets (`8–12 min` in Desktop ADR 0015), so well-behaved hosts reap first and any `acpd` intervention signals a genuine missed-disconnect or headless-node idle tail.
- **`idle_evict_ttl: Duration`** (default `60 min`): Evicts long-idle disconnected `ManagedSession` entries from `EngineInner.sessions` (only when `subscribers == 0`, no live mainline/branch handles, no active turn/compaction/approvals/queued prompts) so Rust memory stays bounded over weeks of uptime.
- **`max_recent_interventions: usize`** (default `64`): Bounded ring capacity for diagnostic intervention history.

**Strict Eligibility Safety Guard (Zero False Kills):**

A session's mainline handle is eligible for backstop disconnect ONLY when ALL hold:
- `sess.live.is_some()`
- `sess.state.header.status` is `Idle` or `Error` (never `Running`, `Connecting`, or `NeedsPermission`)
- `!sess.compacting && sess.active_compaction_gen.is_none()`
- `sess.active_turn_cancel.is_none() && sess.detached_bg_wait_gen.is_none()`
- `sess.semantic.active_background_count() == 0`
- `!sess.state.goal.as_ref().is_some_and(|g| g.status == GoalStatus::Active)`
- `sess.queued_prompts.is_empty() && sess.steer_buffer.is_empty()`
- `sess.active_branch_turns.is_empty()`
- No pending approvals or pending hooks exist for `session_id`
- `sess.last_activity_at.elapsed() >= idle_disconnect_ttl` (tracked via `tokio::time::Instant` so virtual-clock `tokio::time::pause()` tests are 100% deterministic).

Idle side-branch handles (`live_branches`) not in `active_branch_turns` follow the same `idle_disconnect_ttl` guard.

### 3. Single-Owner Transfer Staging Retention (`FileTransferManager`)

- `FileTransferManager` is the single authoritative owner of transfer staging (`POLYGLOT_TRANSFER_STAGING_DIR` / `Temp/polyglot-acpd-transfers`).
- `prune_stale_entries_now()` enforces age expiry (24h stale `.part`, 7d committed files) plus an oldest-first `DEFAULT_STAGING_MAX_BYTES` (`200 MiB`) cap while skipping active in-flight transfer paths, skipping symlinks, and collapsing empty directories deepest-first.
- The background reaper loop runs `prune_stale_entries_now()` on startup and hourly inside `tokio::task::spawn_blocking` (independent of active session count).

### 4. Synchronous Inspection & Deterministic Invariant Enforcement

- Expose `AcpdEngine::reap_idle_once(&self) -> ReaperSweepReport` and `AcpdEngine::resource_telemetry(&self) -> EngineResourceTelemetry` for deterministic verification, FFI/daemon health probes, and explicit host-triggered sweeps.
- `AcpdEngine::shutdown()` flips the sticky `shutdown_tx` watch channel, drains pending approvals/hooks/auth cancels in canonical lock order (`sessions -> approvals -> pending_hooks -> auth_cancels`), and closes all live transports cleanly. When `reap_idle_once()` evicts a session, it emits an outbound `session.evicted` event so embedded hosts clear local registration state and re-hydrate cleanly on future turns.
- Enforce pairing and reaping invariants across two focused suites:
  - `crates/acpd-core/src/runtime/tests/liveness_invariants.rs`: Tracks every spawned mock transport via `LiveTransportGuard` in `ChaosTransportFactory` and asserts `live == 0`, `live_mainline_count == 0`, `live_branch_count == 0`, `pending_approval_count == 0`, and `pending_hook_count == 0` after every chaos, cancel, EOF, compaction, and shutdown path.
  - `crates/acpd-core/src/runtime/tests/resource_invariants.rs`: Uses `tokio::time::pause()` to prove active/approval-blocked sessions are never reaped, missed-disconnect `Idle` and stale `Error` sessions disconnect at `idle_disconnect_ttl` and evict at `idle_evict_ttl`, disconnected sessions remain resumable, and `shutdown()` clears pending approvals.

---

## Consequences

- **Bounded 7×24 Rust engine footprint:** Both embedded FFI and headless `acpd-daemon` nodes now have an automatic, test-verified ceiling on live child processes and resident session state.
- **Sawtooth visibility instead of silent masking:** Backstop reaper interventions are explicitly counted and surfaced as warnings, preserving engineering pressure to keep primary paths leak-free.
- **Zero wall-clock flakiness:** Activity timestamps use `tokio::time::Instant`, enabling sub-second `tokio::time::pause()` multi-hour/multi-day simulation tests in CI.
