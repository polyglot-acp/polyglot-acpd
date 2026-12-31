# `acpd-core::runtime::prompt` — Mainline Prompt Turn, Steering, Compaction & Delegation

Secondary responsibility index for mainline prompt orchestration (`AGENTS.md §2`, `ADR 0002`, `ADR 0003`, `ADR 0004`).

## Layered Acyclic Architecture (`cycles == 0` within `runtime/prompt/`)

Modules are organized in strict top-down dependency order across 7 layers (11 single-responsibility submodules + thin `mod.rs` facade) so lower layers never depend on upper layers:

- `mod.rs` — Thin module root and `pub(super)` facade declaring all 11 submodules and re-exporting cross-module helpers (`build_blocks_from_attachments`, `try_reserve_turn_status`).
- **Layer 0 (Pure Helpers & Atomic Reservation):**
  - `attachments.rs` — Converts Hub Protocol v1 `PromptAttachmentInput` payloads into ACP `ContentBlock` arrays (`build_blocks_from_attachments`).
  - `reservation.rs` — Atomic generation-stamped reservation helpers (`try_reserve_compaction`, `try_reserve_turn_status`) and `before_prompt` hook rewrite normalization (`apply_before_prompt_rewrite`).
- **Layer 1 (RAII Liveness Guards & Turn-Boundary Config):**
  - `guards.rs` — Generation-checked RAII panic/abort guards (`TurnGuard`, `CompactionGuard`) and generation-guarded error/teardown helpers (`detach_live_handle_if_gen`, `mark_session_error_if_gen`).
  - `config.rs` — Turn-boundary ACP config option application (`apply_config_map_for_turn`).
- **Layer 2 (Session Compaction):**
  - `compaction.rs` — `CompactionExit`, `execute_session_compaction`, `finish_compaction_settlement`, and `pop_next_after_compaction` (strictly Layer 2 with zero reverse imports to `settlement`, `turn`, `cancel`, `delegation`, `steer`, or `dispatch`).
- **Layer 3 (Turn Settlement):**
  - `settlement.rs` — Shared turn settlement state machine (`settle_turn_result`) and early-interrupt settlement (`settle_early_turn_interrupt`).
- **Layer 4 (Turn Execution):**
  - `turn.rs` — Mainline turn loop (`run_prompt_turn`) and detached background waiter (`spawn_detached_background_waiter`).
- **Layer 5 (Cancellation, Delegation & Steering):**
  - `cancel.rs` — `handle_prompt_cancel`, `cancel_session_turn_inner`, and universal cancel safety watchdog (`force_settle_cancelled_if_unchanged*`).
  - `delegation.rs` — Cross-session delegation (`handle_send_to_session`) with cycle/depth and permission-escalation guards (`TD-002a`).
  - `steer.rs` — Tier-1 native steering and Tier-2 tool-boundary / hard-interrupt escalation (`handle_prompt_steer`).
- **Layer 6 (Inbound Command Dispatch):**
  - `dispatch.rs` — Hub Protocol v1 entrypoints (`handle_prompt_send`, `handle_prompt_queue_control`, `handle_session_compact`).

## Concurrency & Lock-Ordering Invariants

- Every critical section holding `self.inner.sessions.lock().await` MUST only await `drain_*_approvals_under_sessions_lock` (strict `sessions -> approvals` lock order, never `approvals -> sessions` and never holding `sessions` across external RPC `.await`).
- All `oneshot::Receiver` interrupt handles preserve `turn_cancel_closed` / `cancel_rx_closed` guards so completed oneshots are never polled twice.
- Every early-exit path preserves `TurnGuard` / `CompactionGuard` `arm`/`disarm` symmetry.

## Known Cross-Module Cycle Boundary

- Within `runtime/prompt/`, all 11 submodules form a strict DAG (`cycles == 0`).
- Across `runtime/`, the pre-existing cross-module method cycle between `child_completion.rs` (`deliver_child_completed_to_local_parent` -> `run_prompt_turn`) and `prompt/turn.rs` (`run_prompt_turn` -> `reserve_turn_on_session` / `take_child_completed_event` / `emit_and_deliver_child_completed*`) remains unchanged by this structural decomposition.

## Upstream / Downstream Map

- **Upstream callers:** `crate::runtime::AcpdEngine::handle_envelope`, `crate::runtime::child_completion`, `crate::runtime::branch::dispatch` (`build_blocks_from_attachments`).
- **Downstream callees:** `crate::runtime::{connection, approval, hook, child_completion, inventory}`, `crate::reducer::SessionState`, `crate::transfer`, `crate::config::{RuntimeConfig, HostPolicy}`.
