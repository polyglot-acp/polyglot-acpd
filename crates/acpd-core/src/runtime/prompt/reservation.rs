//! Atomic session reservation and `before_prompt` rewrite helpers (Layer 0).
//!
//! # Callers (upstream)
//! - `crate::runtime::child_completion` (`reserve_turn_on_session`, `deliver_child_completed_to_local_parent`)
//! - `crate::runtime::prompt::{compaction, settlement, turn, steer, dispatch}`
//!
//! # Callees (downstream)
//! - `crate::runtime::ManagedSession` (pure in-lock state transitions; zero `.await` calls)

use tokio::sync::oneshot;

use crate::acp::ContentBlock;
use crate::hub::SessionStatus;
use crate::runtime::{CompactionInterrupt, ManagedSession, QueuedPrompt, TurnInterrupt};

/// Atomically reserves session-exclusive compaction ownership under the `sessions` lock,
/// stamping `compaction_gen`, `active_compaction_gen`, and `active_compaction_cancel`
/// immediately so a cancelled pre-reserved compaction can never ABA-steal a later pass.
pub(super) fn try_reserve_compaction(
    sess: &mut ManagedSession,
) -> Option<(u64, oneshot::Receiver<CompactionInterrupt>)> {
    if sess.compacting || sess.active_compaction_gen.is_some() {
        return None;
    }
    sess.compacting = true;
    sess.compaction_started = false;
    sess.compaction_interrupted = None;
    // Supersede any lingering detached background waiter so it can never clobber an
    // active compaction pass or pop queued prompts out from under `sess.compacting`.
    sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
    sess.detached_bg_wait_gen = None;
    sess.foreground_yield_tx = None;
    sess.cancel_before_turn_start = false;
    sess.state.clear_active_turn_meta();
    if let Some(tx) = sess.active_turn_cancel.take() {
        let _ = tx.send(TurnInterrupt::Disconnected);
    }
    sess.compaction_gen = sess.compaction_gen.wrapping_add(1);
    let gen = sess.compaction_gen;
    sess.active_compaction_gen = Some(gen);
    let (cancel_tx, cancel_rx) = oneshot::channel();
    sess.active_compaction_cancel = Some(cancel_tx);
    Some((gen, cancel_rx))
}

/// Atomically reserves turn execution under the `sessions` lock so concurrent
/// `prompt.send` / `switch_provider` / `compact` commands arriving while an
/// async `before_prompt` hook awaits a Host RPC see a busy session and queue
/// cleanly instead of racing into duplicate turns.
///
/// Returns `Some(reserved_turn_gen)` to pass explicitly into `run_prompt_turn`.
pub(in crate::runtime) fn try_reserve_turn_status(sess: &mut ManagedSession) -> Option<u64> {
    if sess.compacting
        || matches!(
            sess.state.header.status,
            SessionStatus::Running | SessionStatus::Connecting | SessionStatus::NeedsPermission
        )
    {
        return None;
    }
    sess.active_turn_gen = sess.active_turn_gen.wrapping_add(1);
    sess.detached_bg_wait_gen = None;
    sess.foreground_yield_tx = None;
    sess.active_turn_cancel = None;
    sess.cancel_before_turn_start = false;
    sess.state.header.status = if sess.live.is_some() {
        SessionStatus::Running
    } else {
        SessionStatus::Connecting
    };
    Some(sess.active_turn_gen)
}

/// Applies `before_prompt` hook rewrites consistently across `item.prompt` and
/// `item.blocks` (mirroring `prompt.queue.control` `"update"` so prompt-only
/// rewrites reach upstream `session/prompt` even when `item.blocks` is non-empty).
pub(super) fn apply_before_prompt_rewrite(
    item: &mut QueuedPrompt,
    prompt: Option<String>,
    blocks: Option<Vec<ContentBlock>>,
) {
    if let Some(b) = blocks {
        item.blocks = b;
        if let Some(p) = prompt {
            item.prompt = p;
        }
        return;
    }
    if let Some(p) = prompt {
        if !item.blocks.is_empty() {
            if item
                .blocks
                .iter()
                .all(|blk| matches!(blk, ContentBlock::Text { .. }))
            {
                item.blocks = vec![ContentBlock::Text { text: p.clone() }];
            } else if let Some(ContentBlock::Text { text }) = item
                .blocks
                .iter_mut()
                .find(|blk| matches!(blk, ContentBlock::Text { .. }))
            {
                *text = p.clone();
            } else {
                item.blocks
                    .insert(0, ContentBlock::Text { text: p.clone() });
            }
        }
        item.prompt = p;
    }
}
