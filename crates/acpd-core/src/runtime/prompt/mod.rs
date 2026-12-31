//! Mainline prompt dispatch, FIFO queuing, mid-turn steering, compaction, settlement,
//! cancellation, and cross-session delegation (`ADR 0002`, `ADR 0003`, `ADR 0004`).
//!
//! Organized into 11 single-responsibility submodules in strict top-down dependency layers
//! (`cycles == 0` inside `runtime::prompt`):
//! - Layer 0: [`attachments`], [`reservation`]
//! - Layer 1: [`guards`], [`config`]
//! - Layer 2: [`compaction`]
//! - Layer 3: [`settlement`]
//! - Layer 4: [`turn`]
//! - Layer 5: [`cancel`], [`delegation`], [`steer`]
//! - Layer 6: [`dispatch`]
//!
//! # Callers (upstream)
//! - `crate::runtime::AcpdEngine::handle_envelope` (`prompt.send`, `prompt.cancel`,
//!   `prompt.queue.control`, `session.compact`, `orchestration.send_to_session`)
//! - `crate::runtime::child_completion` (`try_reserve_turn_status`, `cancel_session_turn_inner`,
//!   `run_prompt_turn`)
//! - `crate::runtime::branch::dispatch` (`build_blocks_from_attachments`)
//!
//! # Callees (downstream)
//! - `crate::runtime::{connection, approval, hook, child_completion, inventory}`
//! - `crate::reducer::SessionState`, `crate::transfer`, `crate::config::{RuntimeConfig, HostPolicy}`

// Layer 0
mod attachments;
mod reservation;

// Layer 1
mod config;
mod guards;

// Layer 2
mod compaction;

// Layer 3
mod settlement;

// Layer 4
mod turn;

// Layer 5
mod cancel;
mod delegation;
mod steer;

// Layer 6
mod dispatch;

pub(super) use attachments::build_blocks_from_attachments;
pub(super) use reservation::try_reserve_turn_status;
