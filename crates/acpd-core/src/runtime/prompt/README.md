# `acpd-core::runtime::prompt` — Mainline Prompt Turn, Steering, Compaction & Delegation

Secondary responsibility index for mainline prompt orchestration (`AGENTS.md §2`, `ADR 0002`, `ADR 0003`, `ADR 0004`).

## Layered Acyclic Architecture (`cycles == 0` within `runtime/prompt/`)

Modules are organized in strict top-down dependency order so lower layers never depend on upper layers:

- `mod.rs` — Module root and thin `pub(super)` facade re-exporting cross-module helpers (`build_blocks_from_attachments`, `try_reserve_turn_status`). *(Remaining layers 2–6 are extracted incrementally into sibling submodules.)*
- **Layer 0 (Pure Helpers & Atomic Reservation):**
  - `attachments.rs` — Converts Hub Protocol v1 `PromptAttachmentInput` payloads into ACP `ContentBlock` arrays (`build_blocks_from_attachments`).
  - `reservation.rs` — Atomic generation-stamped reservation helpers (`try_reserve_compaction`, `try_reserve_turn_status`) and `before_prompt` hook rewrite normalization (`apply_before_prompt_rewrite`).
- **Layer 1 (RAII Liveness Guards & Turn-Boundary Config):**
  - `guards.rs` — Generation-checked RAII panic/abort guards (`TurnGuard`, `CompactionGuard`) and generation-guarded error/teardown helpers (`detach_live_handle_if_gen`, `mark_session_error_if_gen`).
  - `config.rs` — Turn-boundary ACP config option application (`apply_config_map_for_turn`).

## Concurrency & Lock-Ordering Invariants

- Every critical section holding `self.inner.sessions.lock().await` MUST only await `drain_*_approvals_under_sessions_lock` (strict `sessions -> approvals` lock order, never `approvals -> sessions` and never holding `sessions` across external RPC `.await`).
- All `oneshot::Receiver` interrupt handles preserve `turn_cancel_closed` / `cancel_rx_closed` guards so completed oneshots are never polled twice.

## Upstream / Downstream Map

- **Upstream callers:** `crate::runtime::AcpdEngine::handle_envelope`, `crate::runtime::child_completion`, `crate::runtime::branch::dispatch` (`build_blocks_from_attachments`).
- **Downstream callees:** `crate::runtime::{connection, approval, hook, child_completion}`, `crate::state` (`SessionState`), `crate::providers`, `crate::transfer`, `crate::config::{RuntimeConfig, HostPolicy}`.
